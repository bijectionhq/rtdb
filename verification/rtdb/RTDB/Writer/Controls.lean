import RTDB.Writer.Safety
import RTDB.Multi.Activation
import RTDB.Serve.Lease

namespace RTDB.Writer.Controls

open Session

private def beforeInstall : State := ⟨.install 1 4, 1, 4⟩

private def withoutInstall (s : State) (basis : Nat) : List Effect :=
  if s.applied = basis then [.append s.seen (basis + 1)] else []

theorem append_before_install :
    step beforeInstall (.submit 4) = (beforeInstall, []) ∧
      .append 1 5 ∈ withoutInstall beforeInstall 4 := by decide

private def beforeCatchUp : State := ⟨.install 1 4, 1, 3⟩

private def withoutCatchUp (cover : Nat) : List Effect := [.serve cover]

theorem serve_before_catchup :
    .serve 4 ∉ (step beforeCatchUp (.ledgerInstalled 1)).2 ∧
      .serve 4 ∈ withoutCatchUp 4 := by decide

private def waitingForApply : State := ⟨.writable 1 4, 1, 4⟩

private def withoutApply (through : Nat) : List Effect := [.ack through]

theorem ack_before_apply :
    .ack 5 ∉ (step waitingForApply (.readBack 1 5 true)).2 ∧
      .ack 5 ∈ withoutApply 5 := by decide

private def nextAtSeen (seen : Nat) : Option Nat := some seen

theorem claim_at_seen : nextEpoch 1 = some 2 ∧ ¬ ∀ e, nextAtSeen 1 = some e → 1 < e := by
  refine ⟨rfl, ?_⟩
  intro bad
  exact Nat.lt_irrefl _ (bad 1 rfl)

private def afterAnyFence (same whole : Bool) (applied basis : Nat) : Bool :=
  same && whole && decide (applied = basis)

theorem reappend_after_writer_fence :
    canRetake true true false 4 4 = false ∧ afterAnyFence true true 4 4 = true := by decide

private def publishWhileOpen (base : Nat) : Bool := decide (base = 4)

theorem publish_without_end :
    Multi.Activation.mayPublish .open 4 = false ∧ publishWhileOpen 4 = true := by decide

private def opening : Claim := ⟨7, 2, 0⟩
private def reseal : Claim := ⟨7, 2, 1⟩
private def original : AppendAttempt := ⟨1, 7, 2, 1⟩
private def retry : AppendAttempt := ⟨2, 7, 2, 1⟩

private def retryingLog : FencedLog where
  claimed claim := claim = opening ∨ claim = reseal
  opened claim := claim = opening
  effective owner epoch index := owner = 7 ∧ epoch = 2 ∧ index = 1
  acknowledged _ _ _ := False
  fenced attempt := attempt = retry
  appended attempt index := attempt = original ∧ index = 1
  headLin invoked head := invoked ≤ head
  opening_is_claim _ opened := Or.inl opened
  effective_has_opening := by rintro owner epoch index ⟨rfl, rfl, _⟩; exact ⟨0, rfl⟩
  cover_bounds_earlier := by
    intro claim sealed owner epoch index older
    refine ⟨False.elim, ?_⟩
    rintro ⟨_, rfl, _⟩
    rcases sealed with rfl | rfl <;> simp [opening, reseal] at older
  after_cover := by rintro claim rfl index ⟨_, _, rfl⟩; decide
  appended_effective := by rintro attempt index ⟨rfl, rfl⟩; decide
  definite_fence := by
    rintro attempt rfl index ⟨wrong, _⟩
    have same := congrArg AppendAttempt.call wrong
    simp [retry, original] at same
  epochs_unique := by rintro a b epoch i j ⟨rfl, _, _⟩ ⟨rfl, _, _⟩; rfl
  head_covers_acks := by intro invoked head observed owner epoch index acked; exact False.elim acked

theorem reseal_can_cover_existing_own_record :
    retryingLog.claimed reseal ∧ retryingLog.effective reseal.owner reseal.epoch reseal.cover :=
  ⟨Or.inr rfl, rfl, rfl, rfl⟩

theorem fenced_retry_preserves_original_commit :
    retryingLog.fenced retry ∧ retryingLog.appended original 1 ∧ ¬ retryingLog.appended retry 1 :=
  ⟨rfl, ⟨rfl, rfl⟩, retryingLog.definite_fence rfl 1⟩

end RTDB.Writer.Controls
