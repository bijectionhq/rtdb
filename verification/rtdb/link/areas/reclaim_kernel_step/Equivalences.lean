import RTDB.Link.Generated
import RTDB.Reclaim.Kernel

/-!
Pass D kernel step (`rust/crates/reclaim/src/kernel_step.rs`, b3217c23bf) linked to `RTDB.Reclaim.Kernel`.

`projects_known`, `compacts_through` and `hold_until` are the production contracts of `project_step`,
`compact_through` and `retention_hold_step`. `removal_code`, `skips_code`, `lost_code`, `unread_code`, `owed_code`,
`later_code`, `dropped_code`, `writer_code`, `fence_code` and `suspend_code` are the coded projections of `removal_step`, `skips_coverage_step`, `lost_step`, `unread_step`,
`owed_step`, `later_holds_step`, `original_dropped_first`, `drop_writer_step`, `drop_fence_step` and `suspend_writer_step` in `verification/verus/reclaim_kernel_step/link_projection.rs`.
`disposal_step` is not linked: `verdictWith` decides over the whole `Evidence` (the ending's database, the keeper
witness, the lineage's parent), which the kernel step receives already judged as `held` and booleans; its Verus
contract `disposal_of` restates `verdictWith` clause for clause.
-/

namespace RTDB.Link.reclaim_kernel_step

/-- `project_step` over the range count of the certified frames is `project`. -/
theorem link_projects_known (after through certifiedPrefix : Nat) (frames : Nat → Bool) :
    projects_known (after : Int) (through : Int) (certifiedPrefix : Int)
        (RTDB.Reclaim.Kernel.countIn frames after through : Int) ↔
      RTDB.Reclaim.Kernel.project ⟨certifiedPrefix, frames⟩ after through = .known := by
  unfold projects_known RTDB.Reclaim.Kernel.project
  by_cases hb : after < certifiedPrefix ∨ through < after
  · rw [ite_eq_left hb]
    constructor
    · intro h
      exfalso
      omega
    · intro h
      cases h
  · rw [ite_eq_right hb]
    by_cases he : after = through
    · rw [ite_eq_left he]
      constructor
      · intro _
        rfl
      · intro _
        omega
    · rw [ite_eq_right he]
      by_cases hk : RTDB.Reclaim.Kernel.countIn frames after through = through - after
      · rw [ite_eq_left hk]
        constructor
        · intro _
          rfl
        · intro _
          omega
      · rw [ite_eq_right hk]
        constructor
        · intro h
          exfalso
          omega
        · intro h
          cases h

/-- `compact_through` is `compactThrough`: `saturating_sub(1)` is truncated subtraction. -/
theorem link_compacts_through (retainedFrom puncturedThrough settledThrough : Nat) (pin : Option Nat) :
    compacts_through (retainedFrom : Int) (puncturedThrough : Int) (settledThrough : Int)
        (match pin with
          | some held => some (held : Int)
          | none => none) =
      (RTDB.Reclaim.Kernel.compactThrough retainedFrom puncturedThrough settledThrough pin : Int) := by
  cases pin <;>
    simp only [compacts_through, RTDB.Reclaim.Kernel.compactThrough, RTDB.Reclaim.Kernel.compactFloor,
      Nat.min_def] <;>
    (repeat' split) <;>
    omega

/-- `retention_hold_step` on the deadline `retention_hold_active` passes (only a drop's) and the keeper witness's floor
is `retentionHoldActive`: its lapse, the kernel's `witness_passed` contract, is `Logkeeper.WitnessedTime`'s
`Witness.passed`. -/
theorem link_hold_until (ending : RTDB.Reclaim.Kernel.Ending) (tombstonePresent lineageDestroyed : Bool)
    (witness : Logkeeper.WitnessedTime.Witness) :
    hold_until (RTDB.Reclaim.Kernel.disposeDue ending.kind) tombstonePresent lineageDestroyed witness.floor =
      RTDB.Reclaim.Kernel.retentionHoldActive ending tombstonePresent lineageDestroyed witness := by
  obtain ⟨database, endPosition, kind⟩ := ending
  obtain ⟨floor, ceiling⟩ := witness
  cases kind with
  | dropped retainUntil =>
    cases retainUntil with
    | none =>
      simp [hold_until, RTDB.Reclaim.Kernel.disposeDue, RTDB.Reclaim.Kernel.retentionHoldActive]
    | some deadline =>
      cases floor with
      | none =>
        cases tombstonePresent <;> cases lineageDestroyed <;>
          simp [hold_until, witness_passed, RTDB.Reclaim.Kernel.disposeDue, RTDB.Reclaim.Kernel.retentionHoldActive,
            Logkeeper.WitnessedTime.Witness.passed_none]
      | some lower =>
        by_cases hl : deadline ≤ lower <;> cases tombstonePresent <;> cases lineageDestroyed <;>
          simp [hold_until, witness_passed, RTDB.Reclaim.Kernel.disposeDue, RTDB.Reclaim.Kernel.retentionHoldActive,
            Logkeeper.WitnessedTime.Witness.passed_some, hl]
  | lost successor =>
    simp [hold_until, RTDB.Reclaim.Kernel.disposeDue, RTDB.Reclaim.Kernel.retentionHoldActive]
  | unborn =>
    simp [hold_until, RTDB.Reclaim.Kernel.disposeDue, RTDB.Reclaim.Kernel.retentionHoldActive]
  | unsealedFork inheritedCut =>
    simp [hold_until, RTDB.Reclaim.Kernel.disposeDue, RTDB.Reclaim.Kernel.retentionHoldActive]

/-- The coverage a `coverage_known` flag stands for. -/
private def coverageOf (known : Bool) : RTDB.Reclaim.Kernel.Coverage :=
  if known then .known else .unknown

private def removed : Except Unit RTDB.Reclaim.Kernel.Removal → Int × Int
  | .ok (.keep .unknownCoverage) => (0, 0)
  | .ok (.keep .unsettledRetirement) => (1, 0)
  | .ok (.keep (.reachableBy reader)) => (2, (reader : Int))
  | .ok (.keep .liveClaim) => (3, 0)
  | .ok .delete => (4, 0)
  | .error _ => (5, 0)

/-- `removal_step` on complete reachability evidence (the caller's `reach(..)?` aborts on missing evidence first) is
`decideRemoval`. -/
theorem link_removal_code (coverageKnown unsettled : Bool) (reached : Option Nat) (unrootedTail liveClaim : Bool) :
    removal_code coverageKnown unsettled reached unrootedTail liveClaim =
      removed (RTDB.Reclaim.Kernel.decideRemoval (Missing := Unit) (coverageOf coverageKnown) unsettled
        (.ok reached) unrootedTail liveClaim) := by
  cases coverageKnown <;> cases unsettled <;> cases reached <;> cases unrootedTail <;> cases liveClaim <;>
    simp [removal_code, RTDB.Reclaim.Kernel.decideRemoval, removed, coverageOf]

private def kindCode : RTDB.Reclaim.Kernel.EndingKind → Int
  | .dropped _ => 0
  | .lost _ => 1
  | .unborn => 2
  | .unsealedFork _ => 3

private def cutOf : RTDB.Reclaim.Kernel.EndingKind → Nat
  | .unsealedFork inheritedCut => inheritedCut
  | _ => 0

/-- `skips_coverage_step` is `endingSkipsCoverage`. -/
theorem link_skips_code (ending : RTDB.Reclaim.Kernel.Ending) :
    skips_code (kindCode ending.kind) ending.endPosition (cutOf ending.kind) ↔
      RTDB.Reclaim.Kernel.endingSkipsCoverage ending = true := by
  obtain ⟨database, endPosition, kind⟩ := ending
  cases kind <;> simp [skips_code, kindCode, cutOf, RTDB.Reclaim.Kernel.endingSkipsCoverage]

/-- `lost_step` is `Ending.lost`'s successor: a loss without a successor constructs no ending. -/
theorem link_lost_code (database : RTDB.Reclaim.Kernel.Db) (endPosition : Nat) (successor : Option Nat) :
    RTDB.Reclaim.Kernel.Ending.lost database endPosition successor =
      (lost_code successor).map
        (fun named => (⟨database, endPosition, .lost named⟩ : RTDB.Reclaim.Kernel.Ending)) := by
  cases successor <;> rfl

private def readersCode : RTDB.Reclaim.Kernel.FamilyReaders → Int
  | .unknown => 0
  | .nobody => 1
  | .living => 2

private def unreadStepCode : RTDB.Reclaim.Kernel.UnreadStep → Int
  | .keep => 0
  | .record => 1
  | .excused => 2

private def owedStepCode : RTDB.Reclaim.Kernel.OwedStep → Int
  | .close => 0
  | .record => 1
  | .wait => 2

/-- `owed_step` is `owedStep`. -/
theorem link_owed_code (o : RTDB.Reclaim.Kernel.Owed) :
    owed_code (readersCode o.readers) o.masked o.published o.openedClear o.impossible o.recorded =
      owedStepCode (RTDB.Reclaim.Kernel.owedStep o) := by
  obtain ⟨readers, masked, published, openedClear, impossible, recorded⟩ := o
  cases readers <;> cases masked <;> cases published <;> cases openedClear <;> cases impossible <;> cases recorded <;>
    simp [owed_code, RTDB.Reclaim.Kernel.owedStep, readersCode, owedStepCode]

/-- `unread_step` is `unreadStep`. -/
theorem link_unread_code (dropped staging : Bool) (u : RTDB.Reclaim.Kernel.Unread) :
    unread_code dropped staging u.noHold u.holdCurrent u.recorded (readersCode u.readers) u.accounted =
      unreadStepCode (RTDB.Reclaim.Kernel.unreadStep dropped staging u) := by
  obtain ⟨recorded, noHold, holdCurrent, readers, accounted⟩ := u
  cases dropped <;> cases staging <;> cases recorded <;> cases noHold <;> cases holdCurrent <;> cases readers <;> cases accounted <;>
    simp [unread_code, RTDB.Reclaim.Kernel.unreadStep, readersCode, unreadStepCode]

private def laterCode : RTDB.Reclaim.Kernel.LaterHolds → Int
  | .possible => 0
  | .closedBeforeOrder => 1
  | .branchEndedFirst => 2
  | .originalDroppedFirst => 3

/-- `original_dropped_first` is `originalDroppedFirst`. The rulings are compared as wholes on both sides. -/
theorem link_dropped_code (source founder : Nat) (ruling : RTDB.Reclaim.Kernel.HoldRuling)
    (original : RTDB.Reclaim.Kernel.DroppedOriginal) :
    dropped_code source founder original.database original.founder original.parent original.writerEpoch.isSome
        original.fence.isSome (decide (ruling = original.ruling)) =
      if RTDB.Reclaim.Kernel.originalDroppedFirst source founder ruling original = true then 1 else 0 := by
  obtain ⟨name, own, above, other, writer, fence⟩ := original
  cases own with
  | none => simp [dropped_code, RTDB.Reclaim.Kernel.originalDroppedFirst]
  | some own =>
    cases above with
    | some above => simp [dropped_code, RTDB.Reclaim.Kernel.originalDroppedFirst]
    | none =>
      cases writer <;> cases fence <;> by_cases named : name = source <;> by_cases first : founder = source <;>
        by_cases itself : own = source <;> by_cases same : ruling = other <;>
        simp [dropped_code, RTDB.Reclaim.Kernel.originalDroppedFirst, named, first, itself, same]

/-- What `later_holds_step` asks of `original_dropped_first`. Without every one of the four nothing is settled. -/
private def settles (parent founder : Option Nat) (ruling : Option RTDB.Reclaim.Kernel.HoldRuling)
    (original : Option RTDB.Reclaim.Kernel.DroppedOriginal) : Bool :=
  match parent, founder, ruling, original with
  | some parent, some founder, some ruling, some original => RTDB.Reclaim.Kernel.originalDroppedFirst parent founder ruling original
  | _, _, _, _ => false

/-- `later_holds_step` is `laterHolds` on an order that names no end. -/
theorem link_later_code_without_an_end (database : Nat) (founder parent writer : Option Nat) (branch original : Nat)
    (ruling : Option RTDB.Reclaim.Kernel.HoldRuling) (dropped : Option RTDB.Reclaim.Kernel.DroppedOriginal) :
    later_code database founder parent false writer.isSome branch original (settles parent founder ruling dropped) =
      laterCode (RTDB.Reclaim.Kernel.laterHolds ⟨database, founder, parent, none, writer, ruling, dropped⟩) := by
  cases parent with
  | some source =>
    cases founder with
    | none => simp [later_code, RTDB.Reclaim.Kernel.laterHolds, laterCode]
    | some first =>
      cases writer with
      | none => simp [later_code, RTDB.Reclaim.Kernel.laterHolds, laterCode]
      | some epoch =>
        cases ruling with
        | none => simp [later_code, RTDB.Reclaim.Kernel.laterHolds, laterCode, settles]
        | some ruling =>
          cases dropped with
          | none => simp [later_code, RTDB.Reclaim.Kernel.laterHolds, laterCode, settles]
          | some dropped =>
            cases answer : RTDB.Reclaim.Kernel.originalDroppedFirst source first ruling dropped <;>
              simp [later_code, RTDB.Reclaim.Kernel.laterHolds, laterCode, settles, answer]
  | none =>
    cases founder with
    | none => simp [later_code, RTDB.Reclaim.Kernel.laterHolds, laterCode]
    | some first =>
      cases writer <;> by_cases same : first = database <;> simp [later_code, RTDB.Reclaim.Kernel.laterHolds, laterCode, same]

/-- `later_holds_step` is `laterHolds` on an order that names the end of a branch. -/
theorem link_later_code_with_an_end (database : Nat) (founder parent writer : Option Nat) (branch original : Nat)
    (ruling : Option RTDB.Reclaim.Kernel.HoldRuling) (dropped : Option RTDB.Reclaim.Kernel.DroppedOriginal) :
    later_code database founder parent true writer.isSome branch original (settles parent founder ruling dropped) =
      laterCode (RTDB.Reclaim.Kernel.laterHolds ⟨database, founder, parent, some ⟨branch, original⟩, writer, ruling, dropped⟩) := by
  cases parent with
  | none => cases founder <;> simp [later_code, RTDB.Reclaim.Kernel.laterHolds, laterCode]
  | some source =>
    cases founder <;> by_cases named : branch = database <;> by_cases recorded : original = source <;>
      simp [later_code, RTDB.Reclaim.Kernel.laterHolds, laterCode, named, recorded]

/-- `later_holds_step` is `laterHolds`. -/
theorem link_later_code (database : Nat) (founder parent writer : Option Nat) (ended : Bool) (branch original : Nat)
    (ruling : Option RTDB.Reclaim.Kernel.HoldRuling) (dropped : Option RTDB.Reclaim.Kernel.DroppedOriginal) :
    later_code database founder parent ended writer.isSome branch original (settles parent founder ruling dropped) =
      laterCode (RTDB.Reclaim.Kernel.laterHolds
        ⟨database, founder, parent, if ended then some ⟨branch, original⟩ else none, writer, ruling, dropped⟩) := by
  cases ended with
  | false => exact link_later_code_without_an_end database founder parent writer branch original ruling dropped
  | true => exact link_later_code_with_an_end database founder parent writer branch original ruling dropped

/-- `drop_writer_step` is `dropWriter`. -/
theorem link_writer_code (named current : Nat) (suspended : Option Nat) (barred : Bool) :
    writer_code named current suspended barred =
      if RTDB.Reclaim.Kernel.dropWriter named current suspended barred then 1 else 0 := by
  cases suspended with
  | none => cases barred <;> by_cases same : named = current <;> simp [writer_code, RTDB.Reclaim.Kernel.dropWriter, same]
  | some epoch =>
    by_cases same : named = current
    · subst same
      by_cases frozen : epoch = named
      · subst frozen; cases barred <;> simp [writer_code, RTDB.Reclaim.Kernel.dropWriter]
      · cases barred <;> simp [writer_code, RTDB.Reclaim.Kernel.dropWriter, frozen, Ne.symm frozen]
    · by_cases frozen : epoch = named
      · subst frozen; cases barred <;> simp [writer_code, RTDB.Reclaim.Kernel.dropWriter, same]
      · cases barred <;> simp [writer_code, RTDB.Reclaim.Kernel.dropWriter, same, frozen, Ne.symm frozen]

/-- `drop_fence_step` is `dropFence`. -/
theorem link_fence_code (told read fence : Option Nat) (barred : Bool) :
    fence_code told read fence barred = if RTDB.Reclaim.Kernel.dropFence told read fence barred then 1 else 0 := by
  cases told <;> cases fence <;> cases read <;> cases barred <;> simp [fence_code, RTDB.Reclaim.Kernel.dropFence]

private def suspendCode : RTDB.Reclaim.Kernel.SuspendWriter → Int
  | .frozen => 0
  | .newer => 1
  | .retired => 2

/-- `suspend_writer_step` is `suspendWriter`. -/
theorem link_suspend_code (named current retired : Nat) :
    suspend_code named current retired = suspendCode (RTDB.Reclaim.Kernel.suspendWriter named current retired) := by
  by_cases gone : named ≤ retired <;> by_cases ahead : current < named <;>
    simp [suspend_code, RTDB.Reclaim.Kernel.suspendWriter, suspendCode, gone, ahead]

end RTDB.Link.reclaim_kernel_step
