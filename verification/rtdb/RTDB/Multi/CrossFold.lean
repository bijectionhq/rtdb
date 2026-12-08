import Std

set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

/-!
SHARD-v1 §6 (Apply names an earlier version, V1's one exception), §10 "One participant ⇒ one record": the fold of the
cross-shard records.

(a) On a log that is not multiplexed every `Slot`, `Settle`, `Apply` and `Void` is refused before its header's witness
folds (`a_cross_shard_record_outside_a_multiplexed_log_is_refused`), and every other record passes the guard and folds
exactly as a replay without the cross-shard arms folds it (`every_other_record_folds_as_before`, `applyFrameBefore`), so N = 1 replays as
before.
(b) On home's multiplexed log a `Slot`, a coordinator's `Settle` and a `Void` fold no row and no metadata
(`a_slot_settle_or_void_folds_nothing`).
(c) An `Apply{slot, share}` folds its share's resolved transaction at position `slot`, unless a root whose frontier
reaches the `Apply`'s own frame version holds it (`an_apply_folds_its_share_at_its_slot`); every path folds a frame at
the same version (`every_fold_lies_at_the_frame_s_fold_version`: the replay, `stream_record` and `folds_at`); and over
a run of the log a share folds once wherever the participant's stream holds one ending of the slot
(`a_share_folds_once_at_its_slot`). That the stream holds one ending is `RTDB.Multi.LostEnding`'s
`a_participant_never_gets_two_endings`, and that no transaction of the stream lies at the slot's version is V1 (the
version is the participant's `Slot` frame's), both premises here.
(d) An `Apply`'s masking class and its commit-beyond-erasure class are its share's (`an_apply_classifies_as_its_share`).
(e) A share that is not one resolved transaction is refused wherever it is classified, and wherever it is folded
(`an_invalid_share_is_refused`); a replay skips the fold of a frame a root already holds without reading it, so a rooted
`Apply` is refused at classification only, which every append and every masking check reads.

The share a participant folds is `share_for`: the coordinator's split of the transaction for it, its receipt row kept
only where the participant owns the anchor. The model takes that share as given (`some t`); which rows it holds is the
coordinator's split, not this fold's.

Production correspondence (`shells/cross-fold.json`):
- `rust/crates/tx/src/replay.rs`: `Committed::apply` (the guard before `read_stream` and the witness fold, `applyFrame`;
  the `Slot | Settle | Void` arm, `foldRecord`; the `Apply` arm at `*slot` behind `rooted(frame_version)`, `contrib`),
  `cross_shard` (`crossShard`), `adopted_frame` (rooted at the giver frame's version, folded at the slot).
- `rust/crates/tx/src/log_entry.rs`: `masking`, `commits_beyond_erasure` (`classify`), `share_transaction` and
  `share_for` (`none` refused `rtdb.shard/share-invalid`).
- `rust/crates/writer/src/multi/shard/writer.rs`: `stream_record` (`foldVersion`).
- `rust/crates/writer/src/multi/shard/exact.rs`: `folds_at` (`foldVersion`) and `fold_exact`'s `Apply` arm.
-/

namespace RTDB.Multi.CrossFold

/-- A frame's record: the cross-shard protocol's four, a transaction (its `TxBatch`), or a `Beacon`. An `Apply`'s share
is `some` resolved transaction, or `none` for bytes that decode to none. -/
inductive Kind (Tx : Type) where
  | slot
  | settle
  | void
  | applyOf (slot : Nat) (share : Option Tx)
  | tx (t : Tx)
  | beacon
  deriving DecidableEq

structure Frame (Tx : Type) where
  version : Nat
  kind : Kind Tx
  deriving DecidableEq

inductive Refusal where
  /-- `record.unsupported()`. -/
  | unsupported
  /-- `rtdb.shard/share-invalid`. -/
  | shareInvalid
  deriving DecidableEq

/-- A replay: whether it reads home's multiplexed log, the frontier of the root it opened from (`rooted_through`), the
witnesses folded, the frame versions applied, and the transactions folded with the position each folded at. -/
structure Replay (Tx : Type) where
  multiplexed : Bool
  frontier : Option Nat
  witnesses : List Nat
  applied : List Nat
  folded : List (Nat × Tx)

variable {Tx : Type}

/-- `cross_shard`. -/
def crossShard : Kind Tx → Bool
  | .slot | .settle | .void | .applyOf _ _ => true
  | _ => false

/-- `rooted`: a root whose frontier reaches `v` holds the frame at `v`. -/
def rootedAt (frontier : Option Nat) (v : Nat) : Bool :=
  match frontier with
  | none => false
  | some f => decide (v ≤ f)

/-- The version a frame folds at (`folds_at`, `stream_record`): an `Apply`'s slot, every other frame's own. -/
def foldVersion (f : Frame Tx) : Nat :=
  match f.kind with
  | .applyOf slot _ => slot
  | _ => f.version

/-- What a frame adds to the folded transactions: a transaction at its version and a valid share at its slot, each only
where no root holds its frame; nothing for any other record. -/
def contrib (frontier : Option Nat) (f : Frame Tx) : List (Nat × Tx) :=
  match f.kind with
  | .tx t => if rootedAt frontier f.version then [] else [(f.version, t)]
  | .applyOf slot (some t) => if rootedAt frontier f.version then [] else [(slot, t)]
  | _ => []

/-- A share that is not one resolved transaction. -/
def shareInvalid : Kind Tx → Bool
  | .applyOf _ none => true
  | _ => false

/-- The record's fold (the match of `Committed::apply`): a share is decoded only where the frame is not rooted. -/
def foldRecord (r : Replay Tx) (f : Frame Tx) : Except Refusal (Replay Tx) :=
  if shareInvalid f.kind && !rootedAt r.frontier f.version then .error .shareInvalid
  else .ok { r with folded := r.folded ++ contrib r.frontier f }

/-- `Committed::apply`: the guard, before the frame's stream is read and its witness folds; then the witness, the
record's fold and the advance. -/
def applyFrame (r : Replay Tx) (f : Frame Tx) (w : Nat) : Except Refusal (Replay Tx) :=
  if crossShard f.kind && !r.multiplexed then .error .unsupported
  else foldRecord { r with witnesses := r.witnesses ++ [w], applied := r.applied ++ [f.version] } f

/-- The same replay with no guard and no cross-shard arm: what N = 1 folded before the cross-shard records existed. -/
def applyFrameBefore (r : Replay Tx) (f : Frame Tx) (w : Nat) : Replay Tx :=
  { r with witnesses := r.witnesses ++ [w], applied := r.applied ++ [f.version],
           folded := r.folded ++ contrib r.frontier f }

def andThen {α β : Type} : Except Refusal α → (α → Except Refusal β) → Except Refusal β
  | .ok a, k => k a
  | .error e, _ => .error e

/-- A replay of frames, each with the witness its header carries. -/
def run (r : Replay Tx) : List (Frame Tx × Nat) → Except Refusal (Replay Tx)
  | [] => .ok r
  | (f, w) :: rest => andThen (applyFrame r f w) (fun r' => run r' rest)

def contribs (frontier : Option Nat) : List (Frame Tx) → List (Nat × Tx)
  | [] => []
  | f :: fs => contrib frontier f ++ contribs frontier fs

/-- The folds at position `s`. -/
def foldsAt (s : Nat) : List (Nat × Tx) → Nat
  | [] => 0
  | p :: ps => (if p.1 = s then 1 else 0) + foldsAt s ps

/-- Whether a frame is an `Apply` of the slot `s`. -/
def applyCount (s : Nat) (f : Frame Tx) : Nat :=
  match f.kind with
  | .applyOf slot _ => if slot = s then 1 else 0
  | _ => 0

/-- The endings of slot `s` that are `Apply`s among `fs`. -/
def appliesOf (s : Nat) : List (Frame Tx) → Nat
  | [] => 0
  | f :: fs => applyCount s f + appliesOf s fs

/-- `masking` and `commits_beyond_erasure` over a frame's record, `p` the class of a transaction: a slot, a settle, a
void and a beacon are of neither class, an `Apply` is of its share's, and a share that is not one transaction is refused. -/
def classify (p : Tx → Bool) : Kind Tx → Except Refusal Bool
  | .slot | .settle | .void | .beacon => .ok false
  | .applyOf _ (some t) => .ok (p t)
  | .applyOf _ none => .error .shareInvalid
  | .tx t => .ok (p t)

/-! ## (a) Outside a multiplexed log -/

theorem a_cross_shard_record_outside_a_multiplexed_log_is_refused (r : Replay Tx) (f : Frame Tx) (w : Nat)
    (cross : crossShard f.kind = true) (aligned : r.multiplexed = false) : applyFrame r f w = .error .unsupported := by
  simp [applyFrame, cross, aligned]

/-- A frame the guard passes, with no invalid share, folds as before the cross-shard records existed. -/
theorem applyFrame_passes (r : Replay Tx) (f : Frame Tx) (w : Nat)
    (pass : (crossShard f.kind && !r.multiplexed) = false) (valid : shareInvalid f.kind = false) :
    applyFrame r f w = .ok (applyFrameBefore r f w) := by
  unfold applyFrame foldRecord applyFrameBefore
  split
  · rename_i c
    rw [pass] at c
    cases c
  · split
    · rename_i c
      simp [valid] at c
    · rfl

theorem every_other_record_folds_as_before (r : Replay Tx) (f : Frame Tx) (w : Nat)
    (other : crossShard f.kind = false) : applyFrame r f w = .ok (applyFrameBefore r f w) := by
  have valid : shareInvalid f.kind = false := by
    rcases f with ⟨v, k⟩
    cases k <;> simp_all [crossShard, shareInvalid]
  exact applyFrame_passes r f w (by simp [other]) valid

/-! ## (b) A slot, a settle and a void fold nothing -/

theorem a_slot_settle_or_void_folds_nothing (r : Replay Tx) (f : Frame Tx) (w : Nat) (home : r.multiplexed = true)
    (k : f.kind = .slot ∨ f.kind = .settle ∨ f.kind = .void) :
    applyFrame r f w = .ok { r with witnesses := r.witnesses ++ [w], applied := r.applied ++ [f.version] } := by
  have valid : shareInvalid f.kind = false := by
    rcases k with k | k | k <;> simp [k, shareInvalid]
  have empty : contrib r.frontier f = [] := by
    rcases k with k | k | k <;> simp [contrib, k]
  rw [applyFrame_passes r f w (by simp [home]) valid]
  unfold applyFrameBefore
  rw [empty, List.append_nil]

/-! ## (c) An apply folds its share at its slot, once -/

theorem an_apply_folds_its_share_at_its_slot (frontier : Option Nat) (v slot : Nat) (t : Tx) :
    contrib frontier ⟨v, .applyOf slot (some t)⟩ = (if rootedAt frontier v then [] else [(slot, t)]) := by
  rfl

/-- The rootedness is the frame's own version's, never the slot's: a root whose frontier lies between the slot and the
`Apply`'s frame does not hold the share, which then folds. -/
theorem a_root_below_the_apply_s_frame_does_not_hold_its_share (f slot v : Nat) (t : Tx) (below : f < v) :
    contrib (some f) ⟨v, .applyOf slot (some t)⟩ = [(slot, t)] := by
  have : ¬ v ≤ f := by omega
  simp [contrib, rootedAt, this]

theorem every_fold_lies_at_the_frame_s_fold_version (frontier : Option Nat) (f : Frame Tx) :
    ∀ p ∈ contrib frontier f, p.1 = foldVersion f := by
  rcases f with ⟨v, k⟩
  cases k with
  | applyOf slot share =>
    cases share with
    | none => simp [contrib]
    | some t => by_cases r : rootedAt frontier v = true <;> simp [contrib, foldVersion, r]
  | tx t => by_cases r : rootedAt frontier v = true <;> simp [contrib, foldVersion, r]
  | slot => simp [contrib]
  | settle => simp [contrib]
  | void => simp [contrib]
  | beacon => simp [contrib]

theorem applyFrame_ok {r r' : Replay Tx} {f : Frame Tx} {w : Nat} (h : applyFrame r f w = .ok r') :
    r'.folded = r.folded ++ contrib r.frontier f ∧ r'.frontier = r.frontier := by
  unfold applyFrame foldRecord at h
  split at h
  · cases h
  · split at h
    · cases h
    · cases h
      exact ⟨rfl, rfl⟩

theorem run_ok (fs : List (Frame Tx × Nat)) : ∀ (r r' : Replay Tx), run r fs = .ok r' →
    r'.folded = r.folded ++ contribs r.frontier (fs.map Prod.fst) ∧ r'.frontier = r.frontier := by
  induction fs with
  | nil =>
    intro r r' h
    simp only [run] at h
    cases h
    simp [contribs]
  | cons fw rest ih =>
    intro r r' h
    obtain ⟨f, w⟩ := fw
    simp only [run] at h
    cases ha : applyFrame r f w with
    | error e =>
      rw [ha] at h
      exact absurd h (by simp [andThen])
    | ok r1 =>
      rw [ha] at h
      simp only [andThen] at h
      obtain ⟨hf1, hr1⟩ := applyFrame_ok ha
      obtain ⟨hf2, hr2⟩ := ih r1 r' h
      refine ⟨?_, ?_⟩
      · rw [hf2, hf1, hr1]
        simp [contribs, List.append_assoc]
      · rw [hr2, hr1]

theorem foldsAt_append (s : Nat) : ∀ (a b : List (Nat × Tx)), foldsAt s (a ++ b) = foldsAt s a + foldsAt s b
  | [], b => by simp [foldsAt]
  | p :: a, b => by simp only [List.cons_append, foldsAt, foldsAt_append s a b, Nat.add_assoc]

theorem contrib_folds_at_most_its_apply (frontier : Option Nat) (s : Nat) :
    ∀ (f : Frame Tx), (∀ t, f.kind = .tx t → f.version ≠ s) → foldsAt s (contrib frontier f) ≤ applyCount s f
  | ⟨v, .slot⟩, _ => by simp [contrib, foldsAt, applyCount]
  | ⟨v, .settle⟩, _ => by simp [contrib, foldsAt, applyCount]
  | ⟨v, .void⟩, _ => by simp [contrib, foldsAt, applyCount]
  | ⟨v, .beacon⟩, _ => by simp [contrib, foldsAt, applyCount]
  | ⟨v, .applyOf slot none⟩, _ => by simp [contrib, foldsAt, applyCount]
  | ⟨v, .applyOf slot (some t)⟩, _ => by
    by_cases r : rootedAt frontier v = true <;> by_cases e : slot = s <;>
      simp [contrib, foldsAt, applyCount, r, e]
  | ⟨v, .tx t⟩, h => by
    have hv : v ≠ s := h t rfl
    by_cases r : rootedAt frontier v = true <;> simp [contrib, foldsAt, applyCount, r, hv]

theorem contribs_fold_at_most_the_applies (frontier : Option Nat) (s : Nat) :
    ∀ (fs : List (Frame Tx)), (∀ f ∈ fs, ∀ t, f.kind = .tx t → f.version ≠ s) →
      foldsAt s (contribs frontier fs) ≤ appliesOf s fs
  | [], _ => by simp [contribs, foldsAt, appliesOf]
  | f :: fs, noTx => by
    have h1 := contrib_folds_at_most_its_apply frontier s f (noTx f (by simp))
    have h2 := contribs_fold_at_most_the_applies frontier s fs (fun g hg => noTx g (by simp [hg]))
    simp only [contribs, appliesOf, foldsAt_append]
    omega

/-- Over a run of the log, the folds at a slot's version are the share of the slot's one `Apply`, at most once: the
participant's stream holds one ending of the slot (LostEnding) and no transaction at the slot's version (V1). -/
theorem a_share_folds_once_at_its_slot {r r' : Replay Tx} {fws : List (Frame Tx × Nat)} (h : run r fws = .ok r')
    (s : Nat) (noTx : ∀ f ∈ fws.map Prod.fst, ∀ t, f.kind = .tx t → f.version ≠ s)
    (one : appliesOf s (fws.map Prod.fst) ≤ 1) :
    foldsAt s r'.folded = foldsAt s r.folded + foldsAt s (contribs r.frontier (fws.map Prod.fst)) ∧
      foldsAt s (contribs r.frontier (fws.map Prod.fst)) ≤ 1 := by
  obtain ⟨hf, _⟩ := run_ok fws r r' h
  have atMost := contribs_fold_at_most_the_applies r.frontier s (fws.map Prod.fst) noTx
  refine ⟨?_, by omega⟩
  rw [hf, foldsAt_append]

/-! ## (d), (e) Classes and the invalid share -/

theorem an_apply_classifies_as_its_share (p : Tx → Bool) (slot : Nat) (t : Tx) :
    classify p (.applyOf slot (some t)) = classify p (.tx t) := by
  rfl

theorem a_slot_settle_or_void_is_of_no_class (p : Tx → Bool) :
    classify p (.slot : Kind Tx) = .ok false ∧ classify p (.settle : Kind Tx) = .ok false ∧
      classify p (.void : Kind Tx) = .ok false :=
  ⟨rfl, rfl, rfl⟩

theorem an_invalid_share_is_refused (p : Tx → Bool) (r : Replay Tx) (v slot w : Nat) (home : r.multiplexed = true)
    (unrooted : rootedAt r.frontier v = false) :
    classify p (.applyOf slot none : Kind Tx) = .error .shareInvalid ∧
      applyFrame r ⟨v, .applyOf slot none⟩ w = .error .shareInvalid := by
  refine ⟨rfl, ?_⟩
  simp [applyFrame, foldRecord, crossShard, shareInvalid, home, unrooted]

/-! ## Controls -/

namespace Controls

def home : Replay Nat :=
  { multiplexed := true, frontier := none, witnesses := [], applied := [], folded := [] }

/-- Mutation: the share folded at the `Apply`'s frame version. The other participants fold the transaction at its slot
3; this one folds it at 7, a second serialization point. -/
def contribAtFrame (frontier : Option Nat) (f : Frame Nat) : List (Nat × Nat) :=
  match f.kind with
  | .applyOf _ (some t) => if rootedAt frontier f.version then [] else [(f.version, t)]
  | _ => contrib frontier f

theorem folding_the_share_at_its_frame_serializes_it_twice :
    contribAtFrame none ⟨7, .applyOf 3 (some 1)⟩ = [(7, 1)] ∧ contrib none ⟨7, .applyOf 3 (some 1)⟩ = [(3, 1)] := by
  decide

/-- Mutation: rootedness decided by the slot. A root at frontier 5 published before the `Apply` at 7 landed does not
hold the share of slot 3, which the mutant then never folds. -/
def contribRootedBySlot (frontier : Option Nat) (f : Frame Nat) : List (Nat × Nat) :=
  match f.kind with
  | .applyOf slot (some t) => if rootedAt frontier slot then [] else [(slot, t)]
  | _ => contrib frontier f

theorem rooting_by_the_slot_loses_a_late_apply :
    contribRootedBySlot (some 5) ⟨7, .applyOf 3 (some 1)⟩ = [] ∧ contrib (some 5) ⟨7, .applyOf 3 (some 1)⟩ = [(3, 1)] := by
  decide

/-- Mutation: the cross-shard records admitted on a log that is not multiplexed. -/
def applyUnguarded (r : Replay Nat) (f : Frame Nat) (w : Nat) : Except Refusal (Replay Nat) :=
  foldRecord { r with witnesses := r.witnesses ++ [w], applied := r.applied ++ [f.version] } f

def refused {α : Type} : Except Refusal α → Bool
  | .error _ => true
  | .ok _ => false

/-- At N = 1 the mutant folds an `Apply`'s share where the replay refuses the record. -/
theorem admitting_the_records_at_one_shard_folds_a_share :
    refused (applyUnguarded { home with multiplexed := false } ⟨2, .applyOf 1 (some 1)⟩ 0) = false ∧
      refused (applyFrame { home with multiplexed := false } ⟨2, .applyOf 1 (some 1)⟩ 0) = true := by
  decide

/-- Mutation: an `Apply` classified unmasking whatever its share erases. -/
def classifyUnmasking (p : Nat → Bool) : Kind Nat → Except Refusal Bool
  | .applyOf _ _ => .ok false
  | k => classify p k

def holdsClass : Except Refusal Bool → Bool
  | .ok b => b
  | .error _ => false

theorem an_unmasking_apply_hides_its_share_s_erase :
    holdsClass (classifyUnmasking (fun _ => true) (.applyOf 3 (some 1))) = false ∧
      holdsClass (classify (fun _ => true) (.applyOf 3 (some 1) : Kind Nat)) = true := by
  decide

end Controls

end RTDB.Multi.CrossFold
