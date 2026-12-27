import RTDB.Link.Generated
import RTDB.Cell.Standing

/-! `cell-registers/src/standing/parked_step.rs` `erasing` and `resuming`, the contracts of `erase_step` and `resume_step` in
Verus area `parked_step`, are the suspended arms of Lean `RTDB.Cell.Standing.liveStep` for `eraseWhileSuspended` and, without
a quarantine, `beginResume`. Lean takes no selection, so a resume is compared where its selection names the parked cut. -/

namespace RTDB.Link.parked_step

open RTDB.Cell

theorem link_witnessed_spec (translated : Option Nat) (expected : Nat) :
    witnessed_spec translated expected ↔ Standing.terminalVersion translated expected := by
  cases translated <;> simp [witnessed_spec, Standing.terminalVersion]

theorem link_parked_revision_spec (cold : Bool) (seen expected : Nat) :
    parked_revision_spec cold seen expected ↔ Standing.parkedRevision cold seen expected := by
  cases cold <;> simp [parked_revision_spec, Standing.parkedRevision]

theorem link_selects_rule (sameFence : Bool) (cut : Standing.Cut) (verified : Nat)
    (expected : Standing.Expected) (held : Nat) :
    selects_rule sameFence cut.version expected.version cut.position expected.position verified held ↔
      Standing.selectionMatches sameFence cut verified expected held := by
  simp [selects_rule, Standing.selectionMatches, and_assoc]

theorem link_retire_replaced_rule (identity : Standing.SuspensionId) (cut : Standing.Cut)
    (verified retired replaced : Nat) (nonErase : Option Nat) (quarantine : Option Standing.Quarantine) :
    Standing.liveStep (.suspended identity cut verified nonErase retired) quarantine (.restore replaced) =
      .ok (.live (.serving (retire_replaced_rule retired replaced)) quarantine) := by
  have floor : retire_replaced_rule retired replaced = max retired replaced := by
    unfold retire_replaced_rule
    split <;> omega
  simp [Standing.liveStep, floor]

theorem link_blocks_end_rule (service : Standing.Service) (quarantine : Option Standing.Quarantine)
    (decision : Standing.Decision) :
    blocks_end_rule quarantine.isSome decision.isSealed ↔
      Standing.liveStep service quarantine (.finish decision) = .refused .quarantined := by
  cases quarantine <;> cases decision <;> simp [blocks_end_rule, Standing.liveStep, Standing.Decision.isSealed]

def headOf (cut : Standing.Cut) : ParkedHead := ⟨cut.position, cut.version⟩

def seenOf (expected : Standing.Expected) : ParkedHead := ⟨expected.position, expected.version⟩

theorem later_is_max (a b : Nat) : later a b = max a b := by
  unfold later
  split <;> omega

theorem merged_is_mergeNonErase (held found : Option Nat) : merged held found = Standing.mergeNonErase held found := by
  cases held <;> cases found <;> simp [merged, Standing.mergeNonErase, Nat.min_def]

def eraseAnswer (identity : Standing.SuspensionId) (cut nextCut : Standing.Cut) (quarantine : Option Standing.Quarantine) :
    EraseStep → Standing.Outcome Standing.LiveRefusal
  | .Moved => .refused (.headMismatch cut.position cut.version identity)
  | .NotNext => .refused .invalidState
  | .Next held => .ok (.live (.suspended identity nextCut held.verified held.non_erase held.retired) quarantine)

theorem link_erasing (identity : Standing.SuspensionId) (cut nextCut : Standing.Cut) (expected : Standing.Expected)
    (verified retired epoch : Nat) (nonErase found : Option Nat) (quarantine : Option Standing.Quarantine) :
    eraseAnswer identity cut nextCut quarantine
        (erasing (headOf cut) ⟨verified, nonErase, retired⟩ (seenOf expected) (headOf nextCut) epoch found) =
      Standing.liveStep (.suspended identity cut verified nonErase retired) quarantine
        (.eraseWhileSuspended expected nextCut epoch found) := by
  by_cases moved : Standing.mismatched expected cut
  · have differs := moved
    unfold Standing.mismatched at differs
    simp [erasing, headOf, seenOf, Standing.liveStep, eraseAnswer, moved, differs]
  · have same := moved
    unfold Standing.mismatched at same
    by_cases back : nextCut.position < cut.position ∨ nextCut.version ≤ cut.version
    · simp [erasing, headOf, seenOf, Standing.liveStep, eraseAnswer, moved, same, back]
    · cases first : Standing.mergeNonErase nonErase found <;>
        simp [erasing, headOf, seenOf, Standing.liveStep, eraseAnswer, moved, same, back, merged_is_mergeNonErase,
          later_is_max, first, Standing.verifiedAfter]

def resumeAnswer (identity : Standing.SuspensionId) (cut : Standing.Cut) (expected : Standing.Expected)
    (verified successor : Nat) : ResumeStep → Standing.Outcome Standing.LiveRefusal
  | .NonErase position => .refused (.nonEraseObserved position)
  | .Moved => .refused (.headMismatch cut.position cut.version identity)
  | .Retired floor => .refused (.epochRetired floor successor)
  | .After floor =>
    .ok (.live (.resuming identity floor ⟨{ cut with version := expected.version }, verified, successor⟩) none)

theorem link_resuming (identity : Standing.SuspensionId) (cut : Standing.Cut) (expected : Standing.Expected)
    (verified retired through successor : Nat) (nonErase : Option Nat) :
    resumeAnswer identity cut expected verified successor
        (resuming (headOf cut) ⟨verified, nonErase, retired⟩ (seenOf expected) true through identity.writerEpoch successor) =
      Standing.liveStep (.suspended identity cut verified nonErase retired) none
        (.beginResume expected through successor) := by
  cases nonErase with
  | some position => simp [resuming, Standing.liveStep, resumeAnswer]
  | none =>
    by_cases stale : Standing.staleResume expected cut verified
    · have differs := stale
      unfold Standing.staleResume at differs
      simp [resuming, headOf, seenOf, Standing.liveStep, resumeAnswer, stale, differs, or_assoc]
    · have eq_pos : expected.position = cut.position := by unfold Standing.staleResume at stale; omega
      have not_lt_ver : ¬ expected.version < cut.version := by unfold Standing.staleResume at stale; omega
      have not_lt_pos : ¬ verified < cut.position := by unfold Standing.staleResume at stale; omega
      by_cases gone : successor ≤ max retired (max through identity.writerEpoch)
      · simp [resuming, headOf, seenOf, Standing.liveStep, resumeAnswer, stale, eq_pos, not_lt_ver, not_lt_pos, later_is_max, gone]
      · simp [resuming, headOf, seenOf, Standing.liveStep, resumeAnswer, stale, eq_pos, not_lt_ver, not_lt_pos, later_is_max, gone]

#print axioms link_erasing
#print axioms link_resuming

private def seat : Seat → Standing.WriterSeat
  | .Serving => .serving
  | .Ended => .ended
  | .Wake => .wake

theorem link_seat_priority (held ended : Bool) :
    seat (seat_priority held ended) = RTDB.Cell.Standing.writerSeat held ended := by
  cases held <;> cases ended <;> simp [seat_priority, seat, Standing.writerSeat]

theorem link_should_release (unserved : Option Bool) :
    should_release unserved ↔ RTDB.Cell.Standing.releaseAfterPark unserved := by
  simp [should_release, Standing.releaseAfterPark]

#print axioms link_seat_priority
#print axioms link_should_release

end RTDB.Link.parked_step
