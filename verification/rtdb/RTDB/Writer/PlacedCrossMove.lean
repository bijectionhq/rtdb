import Std
import RTDB.Multi.JoinedRead

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
A move of a placed row across shards is one cross-shard transaction (SHARD-v1 §6.1-§6.3, §7, V3).

Within one decision a move is a placed delete at the row's old iid followed by a put at its new iid
(`RTDB.Writer.PlacedMove`). Here the two writes lie at places two shards own:
- `row_places` names the delete's place (its iid's prefix) and the put's (its locality value's), so
  `cross_participants` takes both owners and the anchor's shard, and a move within one shard stays a one-shard write
  (`a_cross_shard_move_takes_both_shards`, `a_move_within_the_anchor_s_shard_is_not_cross_shard`);
- a write deciding alone is refused for a row at a place another shard owns (`misplaced_row`), so a move across shards
  never decides on one shard alone (`a_move_across_shards_never_decides_alone`);
- `retaining_places` keeps each row effect in the share of its place's owner only, so the old place's shard gets the
  delete and the new place's the put (`the_old_shard_s_share_deletes_and_the_new_shard_s_puts`);
- `decide_cross` writes every share whose shard writes a row, and no share at all while a writing shard is no
  participant (`every_row_effect_is_in_a_written_share`, `a_writing_non_participant_writes_no_share`);
- with the shares settled all or nothing, every cut shows the row at exactly one place
  (`with_all_or_nothing_the_row_is_at_exactly_one_place`);
- a concurrent write whose claim was sealed at a read below the move's version, over the moved row, is refused by the
  move's write (`a_write_read_before_the_move_is_refused`, the claim check of `RTDB.Multi.JoinedRead`).

Premises, stated and not proved here: the all-or-nothing settlement of a cross-shard transaction's shares (§6.3, the
open "coordinator" and "lost or refused cross-shard ending" tasks); that a concurrent write's claim is checked against
the move's share on the shard owning the row's old place, across shards at `v - 1` (§13 A4, open) where it decides on
the new place's shard (a write deciding on the old place's shard is serialised by the slot hold, proved below); and that
`placement.shards()` lists every shard owning a place (`hev`).

Source, bound in `shells/placed-row-keys.json`:
- `session/src/connection/placed_route.rs`: `statement_places` for `Dml::Update`, `assigned_places` (the places an
  update reads and the place of the locality value it assigns); no `refuse_cross_move` or `cross_move`.
- `shard/src/owner/writer.rs`: `row_places` (the `DeletePlaced` arm already bound), `misplaced_row` at a
  single-shard write's admission.
- `shard/src/owner/writer/cross.rs`: `ShardWriter::cross_participants`, `decide_cross` (the shares by
  `retaining_places`, the misses).
- `tx/src/transact.rs`: `ResolvedTransact::retaining_places` (bound by the placed-delete rules).

Places and shards are numbers, `owner` the placement map.
-/

namespace RTDB.Writer.PlacedCrossMove

/-! ## Participants -/

/-- A request's row operation, by the place `row_places` gives it. -/
inductive RowOp where
  | put (place : Nat)
  | deletePlaced (place : Nat)
  | other
  deriving DecidableEq

def opPlace : RowOp → Option Nat
  | .put p => some p
  | .deletePlaced p => some p
  | .other => none

/-- `row_places`. -/
def rowPlaces (ops : List RowOp) : List Nat := ops.filterMap opPlace

/-- A move from the place `a` to the place `b`, as the decision stages it: the delete, then the put. -/
def move (a b : Nat) : List RowOp := [RowOp.deletePlaced a, RowOp.put b]

/-- `cross_participants`: `None` while every row place's owner is this writer's shard, else this shard and every
owner. -/
def crossParticipants (owner : Nat → Nat) (self : Nat) (ops : List RowOp) : Option (List Nat) :=
  if ((rowPlaces ops).map owner).all (fun s => decide (s = self)) then none
  else some (self :: (rowPlaces ops).map owner)

theorem a_cross_shard_move_takes_both_shards (owner : Nat → Nat) (self a b : Nat) (other : owner a ≠ owner b) :
    ∃ ps, crossParticipants owner self (move a b) = some ps ∧ owner a ∈ ps ∧ owner b ∈ ps ∧ self ∈ ps := by
  have hr : (rowPlaces (move a b)).map owner = [owner a, owner b] := rfl
  have hn : ¬ ([owner a, owner b].all (fun s => decide (s = self)) = true) := by
    intro h
    simp only [List.all_cons, List.all_nil, Bool.and_true, Bool.and_eq_true, decide_eq_true_eq] at h
    exact other (h.1.trans h.2.symm)
  refine ⟨self :: [owner a, owner b], ?_, by simp, by simp, by simp⟩
  unfold crossParticipants
  rw [hr, ite_eq_right hn]

/-- A move between two places of the anchor's shard is a one-shard write, as at N = 1. -/
theorem a_move_within_the_anchor_s_shard_is_not_cross_shard (owner : Nat → Nat) (self a b : Nat)
    (ha : owner a = self) (hb : owner b = self) : crossParticipants owner self (move a b) = none := by
  have hr : (rowPlaces (move a b)).map owner = [owner a, owner b] := rfl
  have hall : [owner a, owner b].all (fun s => decide (s = self)) = true := by simp [ha, hb]
  unfold crossParticipants
  rw [hr, ite_eq_left hall]

/-- `misplaced_row` at a one-shard write's admission: admitted only while every row place is this shard's. -/
def decideAlone (owner : Nat → Nat) (self : Nat) (ops : List RowOp) : Bool :=
  (rowPlaces ops).all (fun p => decide (owner p = self))

theorem a_move_across_shards_never_decides_alone (owner : Nat → Nat) (self a b : Nat) (other : owner a ≠ owner b) :
    decideAlone owner self (move a b) = false := by
  cases h : decideAlone owner self (move a b) with
  | false => rfl
  | true =>
    have h' : [a, b].all (fun p => decide (owner p = self)) = true := h
    simp only [List.all_cons, List.all_nil, Bool.and_true, Bool.and_eq_true, decide_eq_true_eq] at h'
    exact absurd (h'.1.trans h'.2.symm) other

/-! ## Shares -/

/-- A decision's effect: one that writes no row (`Meta`, `Place`), or a row effect at its place. -/
inductive Effect where
  | «meta»
  | put (place : Nat)
  | deletePlaced (place : Nat)
  deriving DecidableEq

def effectPlace : Effect → Option Nat
  | .«meta» => none
  | .put p => some p
  | .deletePlaced p => some p

/-- `retaining_places` with `owns` the shard's ownership: every effect writing no row, and each row effect at a place
the shard owns. -/
def share (owner : Nat → Nat) (s : Nat) (effects : List Effect) : List Effect :=
  effects.filter (fun e => match effectPlace e with
    | none => true
    | some p => decide (owner p = s))

theorem a_row_effect_lies_in_its_owner_s_share_only (owner : Nat → Nat) (effects : List Effect) (e : Effect) (p : Nat)
    (he : e ∈ effects) (hp : effectPlace e = some p) (s : Nat) : e ∈ share owner s effects ↔ owner p = s := by
  simp [share, List.mem_filter, hp, he]

theorem the_old_shard_s_share_deletes_and_the_new_shard_s_puts (owner : Nat → Nat) (a b : Nat)
    (other : owner a ≠ owner b) (rest : List Effect) :
    Effect.deletePlaced a ∈ share owner (owner a) (Effect.deletePlaced a :: Effect.put b :: rest) ∧
      Effect.put b ∉ share owner (owner a) (Effect.deletePlaced a :: Effect.put b :: rest) ∧
      Effect.put b ∈ share owner (owner b) (Effect.deletePlaced a :: Effect.put b :: rest) ∧
      Effect.deletePlaced a ∉ share owner (owner b) (Effect.deletePlaced a :: Effect.put b :: rest) := by
  have hd : Effect.deletePlaced a ∈ Effect.deletePlaced a :: Effect.put b :: rest := by simp
  have hp : Effect.put b ∈ Effect.deletePlaced a :: Effect.put b :: rest := by simp
  refine ⟨?_, ?_, ?_, ?_⟩
  · exact (a_row_effect_lies_in_its_owner_s_share_only owner _ _ a hd rfl (owner a)).mpr rfl
  · intro h
    exact other ((a_row_effect_lies_in_its_owner_s_share_only owner _ _ b hp rfl (owner a)).mp h).symm
  · exact (a_row_effect_lies_in_its_owner_s_share_only owner _ _ b hp rfl (owner b)).mpr rfl
  · intro h
    exact other ((a_row_effect_lies_in_its_owner_s_share_only owner _ _ a hd rfl (owner b)).mp h)

/-- A share writes a row. -/
def writes (es : List Effect) : Bool := es.any (fun e => (effectPlace e).isSome)

/-- `decide_cross` keeps a shard's share when it writes a row or the shard is the anchor's. -/
def kept (owner : Nat → Nat) (self : Nat) (effects : List Effect) (s : Nat) : Bool :=
  writes (share owner s effects) || decide (s = self)

/-- The shards `decide_cross` misses: kept and no participant. -/
def missed (owner : Nat → Nat) (self : Nat) (participants every : List Nat) (effects : List Effect) : List Nat :=
  every.filter (fun s => kept owner self effects s && !decide (s ∈ participants))

/-- `decide_cross`'s split over `every` (`placement.shards()`, home, this shard and the participants): `Missed` while
any kept shard is no participant, else each kept shard's share. -/
def splitShares (owner : Nat → Nat) (self : Nat) (participants every : List Nat) (effects : List Effect) :
    Except (List Nat) (List (Nat × List Effect)) :=
  if missed owner self participants every effects = [] then
    .ok ((every.filter (fun s => kept owner self effects s)).map (fun s => (s, share owner s effects)))
  else
    .error (missed owner self participants every effects)

/-- No row write is dropped: a split that writes holds the share of every row effect's owner, with that effect. -/
theorem every_row_effect_is_in_a_written_share (owner : Nat → Nat) (self : Nat) (participants every : List Nat)
    (effects : List Effect) (shares : List (Nat × List Effect))
    (h : splitShares owner self participants every effects = .ok shares) (e : Effect) (p : Nat) (he : e ∈ effects)
    (hp : effectPlace e = some p) (hev : owner p ∈ every) :
    (owner p, share owner (owner p) effects) ∈ shares ∧ e ∈ share owner (owner p) effects := by
  have hin : e ∈ share owner (owner p) effects :=
    (a_row_effect_lies_in_its_owner_s_share_only owner effects e p he hp (owner p)).mpr rfl
  refine ⟨?_, hin⟩
  have hw : writes (share owner (owner p) effects) = true := by
    unfold writes
    exact List.any_eq_true.mpr ⟨e, hin, by simp [hp]⟩
  have hk : kept owner self effects (owner p) = true := by simp [kept, hw]
  unfold splitShares at h
  by_cases hm : missed owner self participants every effects = []
  · rw [ite_eq_left hm] at h
    cases h
    exact List.mem_map.mpr ⟨owner p, List.mem_filter.mpr ⟨hev, hk⟩, rfl⟩
  · rw [ite_eq_right hm] at h
    cases h

/-- A shard that writes a row and is no participant makes the split a miss: no share at all is written. -/
theorem a_writing_non_participant_writes_no_share (owner : Nat → Nat) (self : Nat) (participants every : List Nat)
    (effects : List Effect) (s : Nat) (hs : s ∈ every) (hw : writes (share owner s effects) = true)
    (hnp : s ∉ participants) :
    splitShares owner self participants every effects = .error (missed owner self participants every effects) ∧
      s ∈ missed owner self participants every effects := by
  have hmem : s ∈ missed owner self participants every effects := by
    unfold missed
    exact List.mem_filter.mpr ⟨hs, by simp [kept, hw, hnp]⟩
  have hne : ¬ missed owner self participants every effects = [] := by
    intro he
    rw [he] at hmem
    simp at hmem
  refine ⟨?_, hmem⟩
  unfold splitShares
  rw [ite_eq_right hne]

/-! ## All or nothing, and concurrent writes -/

/-- The row in a cut, by which shares of the move it holds (`committed` per shard): at its old place unless the old
place's share committed (its delete), at its new place iff the new place's share committed (its put). -/
def atOld (committed : Nat → Bool) (owner : Nat → Nat) (a : Nat) : Bool := !committed (owner a)
def atNew (committed : Nat → Bool) (owner : Nat → Nat) (b : Nat) : Bool := committed (owner b)

/-- With the transaction's shares settled all or nothing (§6.3, premise `atomic`), no cut shows the row at both places
or at none. -/
theorem with_all_or_nothing_the_row_is_at_exactly_one_place (committed : Nat → Bool) (owner : Nat → Nat) (a b : Nat)
    (atomic : committed (owner a) = committed (owner b)) : atOld committed owner a ≠ atNew committed owner b := by
  unfold atOld atNew
  rw [atomic]
  cases committed (owner b) <;> decide

/-- A concurrent write whose claim was sealed at a read `vr` below the move's version `vm`, with the moved row in its
footprint, is refused by the move's write: it serialises after the move or not at all, and never writes the row back at
its old place from a read that still saw it there. Its claim checked against the move's share at the old place's shard
is the premise (§13 A4). -/
theorem a_write_read_before_the_move_is_refused (vr vm : Nat) (writes : List Nat) (touches : Nat → Bool)
    (hm : vm ∈ writes) (before : vr < vm) (touched : touches vm = true) :
    RTDB.Multi.JoinedRead.unchanged vr writes touches = false := by
  cases h : RTDB.Multi.JoinedRead.unchanged vr writes touches with
  | false => rfl
  | true =>
    unfold RTDB.Multi.JoinedRead.unchanged at h
    have hthis := List.all_eq_true.mp h vm hm
    simp [before, touched] at hthis

/-! ## Controls -/

/-! ## The participant slot hold (coordinator ruling 2026-12-08)

A one-shard write at a moved row's old place decides on the old place's shard `A`, a participant of the move's slot at
`v`. Home grants `A` no version while the slot is open on it (`SlotLedger::holds` in `Home::{grant_for,
grant_slot_for}`), that is, from the slot's grant until `A`'s ending lands; home's grants take increasing versions in
grant order (V1). So the write's version lies below `v`, where the move reads `A` at `v − 1` and sees it
(`RTDB.Multi.CrossCoordinator.a_peer_read_is_its_stream_exactly_at_the_version_below`), or above the ending, where `A`
has folded the move's delete at `v` before deciding (`take_granted` folds its stream through the grant), so it reads
the row deleted at its old place and never resurrects it there. This discharges the old-place half of the concurrency
premise; a write deciding on the new place's shard still rests on §13 A4. -/

/-- A grant of home's: its order among home's grants and its version. -/
structure Grant where
  order : Nat
  version : Nat

/-- (V1 and the hold) A grant to the old place's shard is either before the move's slot or after its ending. -/
theorem the_slot_hold_orders_an_old_place_write_around_the_move (slot ending write : Grant)
    (increasing : ∀ g h : Grant, g.order < h.order → g.version < h.version)
    (held : write.order < slot.order ∨ ending.order < write.order) :
    write.version < slot.version ∨ ending.version < write.version := by
  rcases held with before | after
  · exact Or.inl (increasing write slot before)
  · exact Or.inr (increasing ending write after)

/-- The write is in the move's read of `A` at `v − 1`, or `A`'s state below the write holds the move's delete at
`v`. -/
theorem an_old_place_write_is_read_by_the_move_or_reads_its_delete (v ending w : Nat) (endingAbove : v < ending)
    (ordered : w < v ∨ ending < w) : w ≤ v - 1 ∨ v ≤ w - 1 := by
  omega

namespace Controls

/-- Mutation: participants from the puts' places only, dropping the delete's shard. Anchored at the new place's shard
the move is then taken for a one-shard write, which `misplaced_row` must refuse. -/
def putPlaces (ops : List RowOp) : List Nat :=
  ops.filterMap (fun op => match op with
    | .put p => some p
    | _ => none)

def participantsOfPuts (owner : Nat → Nat) (self : Nat) (ops : List RowOp) : Option (List Nat) :=
  if ((putPlaces ops).map owner).all (fun s => decide (s = self)) then none
  else some (self :: (putPlaces ops).map owner)

theorem dropping_the_delete_s_shard_takes_a_move_for_a_one_shard_write :
    participantsOfPuts (fun p => p) 2 (move 1 2) = none ∧ crossParticipants (fun p => p) 2 (move 1 2) = some [2, 1, 2] ∧
      decideAlone (fun p => p) 2 (move 1 2) = false := by
  decide

/-- Mutation: the delete sent to the new place's shard. The old place's share then holds no delete, so after both
shares commit the row is still at its old place, and at its new one. -/
def shareDeleteAtNew (owner : Nat → Nat) (newPlace s : Nat) (effects : List Effect) : List Effect :=
  effects.filter (fun e => match e with
    | .«meta» => true
    | .put p => decide (owner p = s)
    | .deletePlaced _ => decide (owner newPlace = s))

theorem sending_the_delete_to_the_new_shard_leaves_the_old_row :
    Effect.deletePlaced 1 ∉ shareDeleteAtNew (fun p => p) 2 1 [Effect.deletePlaced 1, Effect.put 2] ∧
      Effect.deletePlaced 1 ∈ shareDeleteAtNew (fun p => p) 2 2 [Effect.deletePlaced 1, Effect.put 2] ∧
      Effect.deletePlaced 1 ∈ share (fun p => p) 1 [Effect.deletePlaced 1, Effect.put 2] := by
  decide

/-- Mutation: the put's share settled without the delete's: a cut shows the row at both places; the delete's without
the put's, at none. -/
theorem settling_one_share_alone_shows_the_row_twice_or_never :
    (atOld (fun s => decide (s = 2)) (fun p => p) 1 = true ∧ atNew (fun s => decide (s = 2)) (fun p => p) 2 = true) ∧
      (atOld (fun s => decide (s = 1)) (fun p => p) 1 = false ∧ atNew (fun s => decide (s = 1)) (fun p => p) 2 = false) := by
  decide

/-- Mutation: a move anchored at the old place's shard decided there alone, uncoordinated; `misplaced_row` refuses it,
and `cross_participants` takes both shards. -/
theorem an_uncoordinated_move_at_the_old_shard_is_refused :
    decideAlone (fun p => p) 1 (move 1 2) = false ∧ crossParticipants (fun p => p) 1 (move 1 2) = some [1, 1, 2] := by
  decide

/-- Mutation: a grant that passes the hold. A write granted between the slot and its ending decides at 7, above the
move's read at `v − 1 = 4` and below the ending at 9, on a state of `A` without the delete. -/
theorem a_grant_past_the_hold_decides_between_the_slot_and_its_ending :
    ¬ ((7 : Nat) ≤ 5 - 1) ∧ (7 : Nat) < 9 := by
  decide

end Controls

end RTDB.Writer.PlacedCrossMove
