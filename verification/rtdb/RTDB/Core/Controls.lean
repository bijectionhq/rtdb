import RTDB.Core.Resolve
import RTDB.Core.Values

namespace RTDB.Core.Controls

private def duplicate : Intake := ⟨.source, ⟨0, 7⟩⟩

private def submissions : List (Intake × Pos) := [(duplicate, 2), (duplicate, 4)]

private def counting : Machine Nat (Batch Unit) := ⟨0, fun count _ => count + 1⟩

private def delivery (t : Time) : Entry Unit := .batch ⟨t, [], none, some duplicate⟩

theorem apply_ignoring_intake_hw_duplicates_resolution :
    Intake.accepts Intake.empty submissions = [(duplicate, 2)] ∧
      ¬ (submissions.map Prod.fst).Nodup ∧
      (fold (Intake.machine counting) [delivery 0, delivery 1]).1 = 1 ∧
      fold counting [delivery 0, delivery 1] = 2 := by
  decide

theorem resume_from_intake_hw_restarts_at_an_applied_submission :
    Intake.resumePoint (Intake.advance Intake.empty duplicate) ≠ some duplicate.coord := by
  decide

theorem fresh_intake_starts_at_the_source_beginning :
    Intake.resumePoint Intake.empty = none := rfl

private def stagedBatch : Batch Unit := ⟨-1, [], none, none⟩

private def stagedDigest : Digest := Vector.replicate 32 0

private def appliedSlot : Option (Entry Unit) := none

theorem staging_keeps_empty_batch_after_the_applied_cut :
    let pipe : Resolve.Pipeline Unit := ⟨[appliedSlot], []⟩
    let ready : Resolve.Staged Unit := ⟨1, stagedDigest, stagedBatch⟩
    let wrong : Resolve.Staged Unit := ⟨0, stagedDigest, stagedBatch⟩
    (pipe.stage wrong).isNone = true ∧
      (pipe.stage ready).map Resolve.Pipeline.applied = some [appliedSlot] ∧
      (pipe.stage ready).map Resolve.Pipeline.resolverView = some [appliedSlot, some (.batch stagedBatch)] := by
  decide

theorem signed_iid_comparison_inverts_the_unsigned_boundary :
    Values.arrowWordBefore 0#64 0x8000000000000000#64 ∧
      (0#64).slt 0x8000000000000000#64 = false := by
  unfold Values.arrowWordBefore
  decide

theorem iid_leaf_comparison_uses_head_order_and_descending_row :
    Values.arrowRowBefore 0#64 1#64 0#64 0#64 0 0 ∧
      ¬ Values.arrowRowBefore 1#64 0#64 0#64 0#64 0 0 ∧
      Values.arrowRowBefore 0#64 0#64 0#64 0#64 1 0 ∧
      ¬ Values.arrowRowBefore 0#64 0#64 0#64 0#64 0 1 ∧
      Values.iidRowRank [] 1 < Values.iidRowRank [] 0 := by
  unfold Values.arrowRowBefore Values.arrowWordBefore
  decide

private def redacted : Resolve.Receipt.State Unit := fun _ => some (.redacted 3 10)

private def ticket : Resolve.Receipt.Ticket := ⟨⟨"principal", "retry"⟩, 10⟩

theorem redacted_retry_claims_success_violates_definite_refusal (body : Digest) :
    Resolve.Receipt.admit redacted ticket 9 body = .unverifiable 3 ∧
      Resolve.Receipt.admit redacted ticket 9 body ≠ .original 3 () := by
  refine ⟨rfl, ?_⟩
  intro claimed
  change Resolve.Receipt.Decision.unverifiable 3 = Resolve.Receipt.Decision.original 3 () at claimed
  cases claimed

open Resolve.Maude in
theorem blind_resolution_loses_an_increment : ∃ s, Reachable .blind s ∧ s.revision ≠ s.value := by
  let p : Stage := ⟨0, 1⟩
  let a := setPending init .left (some p)
  let b := setPending a .right (some p)
  let c := setPending { b with revision := 1, value := 1 } .left none
  let d := setPending { c with revision := 2, value := 1 } .right none
  have first : Step .blind init a := .stage _ _ rfl (by intro h; cases h)
  have second : Step .blind a b := .stage _ _ rfl (by intro h; cases h)
  have third : Step .blind b c := .commit b .left p rfl (Or.inl rfl)
  have fourth : Step .blind c d := .commit c .right p rfl (Or.inl rfl)
  exact ⟨d, .next (.next (.next (.next .initial first) second) third) fourth, by decide⟩

end RTDB.Core.Controls
