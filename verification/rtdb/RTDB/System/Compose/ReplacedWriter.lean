import RTDB.Log.Contract
import Logkeeper.ReplacedWriter
import RTDB.System.Compose.RecordedJournal

set_option autoImplicit false

/-!
# What RTDB owes Logkeeper's replaced writer

Logkeeper's `replaced_writer` takes one structure of premises for each owner. This module derives two of them.

* `Register` says that the head named the replaced segment and that the successor's key was live when the CAS landed.
  `register_of_moves` reads both from the run: only the seal of a hot head records a new sealed segment
  (`sealed_by`), and that step has both guards. A deployment run that contains the CAS needs no premise about the
  register beside the run. The premise did not vanish. It is the guard of one step of `KeeperRun.Execution`, so
  that production refines those steps is what remains to prove of the head register and the key home.
  `register_of_recorded_moves` is the same for `RecordedJournal`, where a roll is a move of its own.
* `ImageFolds` says that the image behind a checkpoint folds to the digest it carries. `image_folds` derives it
  from two facts about how RTDB writes a root. `Roots` is the first: a root's digest is the digest of the root before
  it, or of the birth, linked over the frames between the two cuts. The second is that the image holds the records of
  the log through its cut.

The first fact is the Verus contract of `FrameChain` (`rust/crates/tx/src/replay/chain.rs`,
`linked`), which every root that a writer publishes goes through (`FlushRead::chain_at`). `FrameChain::anchored` takes
the pair of digest and cut from its caller, so that the earlier root was read whole rests on reading.
The second is `System.RecoveredState.Made.exact`: an image whose last packet ends on the digest of the log holds the
log's records. `System.PresentedImage.owes_of_folds` gives both facts from the digest alone, with the image as its own
log.

Lean was not run on this file.
-/

namespace RTDB.System.Compose.ReplacedWriter

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.ReplacedWriter (Setting Register ImageFolds)

section Register

variable {K W R D X : Type} [DecidableEq K] {H : ChainHash D R} {d0 : D}

/-- Only the seal of a hot head records a sealed segment. It names the head's segment, and its next value had its key. -/
theorem sealed_by {s t : Sys K W R X} (step : Step H d0 s t) {S : Nat} {r : SealRec K}
    (before : s.sealed S ≠ some r) (after : t.sealed S = some r) :
    ∃ nx, s.head = .hot S ∧ KeyReady s nx ∧ t.head = nx.toHead r.E := by
  cases step with
  | sealTo T F E nx _ hot _ _ _ key =>
    have after : upd s.sealed T (some ⟨E, F, s.now⟩) S = some r := after
    by_cases same : S = T
    · subst same
      rw [upd_same] at after
      cases Option.some.inj after
      exact ⟨nx, hot, key, rfl⟩
    · rw [upd_apply, ite_eq_right same] at after
      exact absurd after before
  | _ => exact absurd after before

/-- The two premises about the head register are guards of the step that the CAS took. -/
theorem register_of_step {w : Setting K W R D X} (inv : Inv w.before)
    (step : Step H d0 w.before w.after) : Register w := by
  have recorded : w.after.sealed w.S = some ⟨w.round.cut, w.certified, w.before.now⟩ :=
    upd_same _ _ _
  have fresh : w.before.sealed w.S ≠ some ⟨w.round.cut, w.certified, w.before.now⟩ := by
    intro old
    obtain ⟨_, _, _, past⟩ := inv.sealed_inst _ _ old
    exact Nat.lt_irrefl _ past
  obtain ⟨nx, hot, key, head⟩ := sealed_by step fresh recorded
  have named : nx = .hot w.T := by
    cases nx with
    | hot T =>
      have same : (Head.hot w.T : Head R) = .hot T := head
      injection same with same
      rw [same]
    | cold root =>
      have clash : (Head.hot w.T : Head R) = .cold w.round.cut root := head
      cases clash
    | done expected =>
      have clash : (Head.hot w.T : Head R) = .done := head
      cases clash
  rw [named] at key
  exact ⟨hot, key⟩

/-- A run of the backend that contains the CAS gives them. -/
theorem register_of_moves {V : Type} {H : ChainHash D (Database.Slot V)} (inj : ChainInjective H)
    {w : Setting Nat W (Database.Slot V) D X} {home : DatabaseId}
    {c u : LogkeeperJournal.Service W V X} {a : LogkeeperJournal.Act}
    (reach : Reachable H d0 c.keeper) (move : LogkeeperJournal.Moves H d0 home c a u)
    (before : w.before = c.keeper) (after : w.after = u.keeper) : Register w := by
  rcases move.keeper with same | step
  · have raised : w.before.ver + 1 = w.before.ver :=
      congrArg Sys.ver (after.trans (same.trans before.symm))
    exact absurd raised (Nat.succ_ne_self _)
  · rw [← before, ← after] at step
    rw [← before] at reach
    exact register_of_step (reachable_inv inj reach) step

/-- The same from a move of the deployment with the recorded epochs, a roll included. -/
theorem register_of_recorded_moves {V : Type} {H : ChainHash D (Database.Slot V)} (inj : ChainInjective H)
    {w : Setting Nat W (Database.Slot V) D X} {home : DatabaseId} {stored : Nat → Nat}
    {c u : RecordedJournal.Service W V X} {a : RecordedJournal.Act} (reach : Reachable H d0 c.log.keeper)
    (move : RecordedJournal.Moves H d0 home stored c a u) (before : w.before = c.log.keeper)
    (after : w.after = u.log.keeper) : Register w := by
  obtain ⟨_, old⟩ := move.older ⟨0, 0⟩
  exact register_of_moves inj reach old before after

end Register

section Image

variable {R D : Type} {H : ChainHash D R} {d0 : D}

/-- The digests that the roots of one log carry. `Roots log cut digest` says that a root at `cut` carries `digest`. The
log may have grown between two roots, and it keeps what the earlier one covers. -/
inductive Roots (H : ChainHash D R) (d0 : D) : (Nat → R) → Nat → D → Prop
  | birth (log : Nat → R) : Roots H d0 log 0 d0
  | next {log later : Nat → R} {cut : Nat} {digest : D} (root : Roots H d0 log cut digest)
      (kept : Agree log later cut) (more : Nat) :
      Roots H d0 later (cut + more) (extend H digest later cut more)

/-- Every root carries the digest of the whole log through its cut. -/
theorem Roots.whole {log : Nat → R} {cut : Nat} {digest : D} (root : Roots H d0 log cut digest) :
    chainTo H d0 log cut = digest := by
  induction root with
  | birth _ => rfl
  | next _ kept _ ih => rw [chainTo_eq_extend, ← chainTo_congr H d0 kept, ih]

/-- The image of such a root folds to its digest when it holds the log's records. -/
theorem image_folds {log : Nat → R} {c : Checkpoint D R} (root : Roots H d0 log c.through c.chain)
    (image : Agree c.root log c.through) : ImageFolds H d0 c :=
  (chainTo_congr H d0 image).trans root.whole

end Image

end RTDB.System.Compose.ReplacedWriter
