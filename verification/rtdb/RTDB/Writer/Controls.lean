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

private def waitingForApply : State := ⟨.writable 1 4 [], 1, 4⟩

private def withoutApply (through : Nat) : List Effect := [.ack through]

theorem ack_before_apply :
    .ack 5 ∉ (step waitingForApply (.readBack 1 5 true)).2 ∧
      .ack 5 ∈ withoutApply 5 := by decide

/-! ## Several groups in flight -/

private def serving : State := ⟨.writable 1 4 [], 1, 4⟩

/-- Two groups of one record each go out while nothing past 4 is applied. -/
theorem two_groups_in_flight :
    (step serving (.submit 4)).2 = [.append 1 5] ∧
      (step (step serving (.submit 4)).1 (.submit 5)).2 = [.append 1 6] ∧
      (step (step serving (.submit 4)).1 (.submit 5)).1 = ⟨.writable 1 4 [5, 6], 1, 4⟩ := by decide

private def twoSent : State := ⟨.writable 1 4 [5, 6], 1, 4⟩

/-- Neither a full pipeline, a busy seat nor a held group lets the next one go. -/
theorem gate_holds_the_next_group :
    (step twoSent (.submit 6 0 { depth := 2 })).2 = [] ∧
      (step twoSent (.submit 6 0 { gate := some .busy })).2 = [] ∧
      (step twoSent (.submit 6 0 { held := true })).2 = [] ∧
      (step twoSent (.submit 6 0 { depth := 3 })).2 = [.append 1 7] := by decide

/-- A sent group is not acknowledged before it is applied. -/
theorem no_ack_from_the_sent_end : (step twoSent (.readBack 1 6 true)).2 = [] := by decide

/-- The groups of two and of three records end at 6 and 9. The log ends inside the second. That group stays in flight. -/
theorem applied_inside_a_group :
    (step ⟨.writable 1 4 [6, 9], 1, 4⟩ (.applied 7)).1 = ⟨.writable 1 4 [9], 1, 7⟩ ∧
      (step ⟨.writable 1 4 [6, 9], 1, 4⟩ (.applied 9)).1 = ⟨.writable 1 4 [], 1, 9⟩ := by decide

/-- A wrong rule: the groups behind a failed one go again whatever became of it. -/
private def againWithoutAsking (s : State) (ends : List BurstStep.Ended) : State :=
  match s.phase with
  | .writable epoch cover flight =>
    { s with phase := .writable epoch cover (flight.take (flight.length - ends.length)) }
  | _ => s

/-- The log may hold the group at 5. The wrong rule sends a second record for that position. The writer sends nothing. -/
theorem held_group_sent_twice :
    (step (step twoSent (.failed [.mayHold, .absent])).1 (.submit 4)).2 = [] ∧
      (step (againWithoutAsking twoSent [.mayHold, .absent]) (.submit 4)).2 = [.append 1 5] := by decide

/-- Groups that nobody holds go again, from the end of the last group that stands. -/
theorem absent_groups_go_again :
    (step (step twoSent (.failed [.absent])).1 (.submit 5)).2 = [.append 1 6] := by decide

/-- The reply of both groups is lost, and the log holds the first alone. A fresh head at 5 makes the writer replay the
first. It acknowledges it, and the second goes out anew at 6. -/
theorem recovery_finds_the_first_group :
    let lost := (step twoSent (.failed [.mayHold, .absent])).1
    let read := step lost (.observe 1 5 4 true)
    let replayed := step read.1 (.applied 5)
    lost = ⟨.recovering 1, 1, 4⟩ ∧ read.2 = [.readThrough 5] ∧ replayed.2 = [.serve 5] ∧
      (step replayed.1 (.readBack 1 5 true)).2 = [.ack 5] ∧
      (step replayed.1 (.submit 5)).2 = [.append 1 6] := by decide

/-- A head of a later epoch ends the writer, and nothing is sent again. -/
theorem later_epoch_ends_recovery :
    step ⟨.recovering 1, 1, 4⟩ (.observe 2 5 4 true) = (⟨.withdrawn, 2, 4⟩, [.demote]) := by decide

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
