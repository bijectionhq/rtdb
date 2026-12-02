import RTDB.Core.History.Time
import RTDB.Log.RecordedPrefix
import RTDB.Recovery.Cursor

set_option autoImplicit false

namespace RTDB.System.Execution

def overlapMatch {Value : Type} {original : Log.View (Log.StoredSlot Value)}
    (window : Log.Page original) (observed : Log.View (Log.StoredSlot Value))
    (position : Nat) : Option Bool := do
  if window.after < position ∧ position ≤ window.through ∧ observed.floor < position then
    let previous ← window.records[position - window.after - 1]?
    let current ← observed.history[position - 1]?
    pure (previous.digest == current.digest)
  else
    none

/-- A changed digest in the retained overlap causes regression, including on an inert slot. -/
theorem stored_overlap_detects_rewrite {Value : Type} {original : Log.View (Log.StoredSlot Value)}
    (window : Log.Page original) (observed : Log.View (Log.StoredSlot Value))
    {position : Nat} (within : window.after < position ∧ position ≤ window.through)
    (readable : observed.floor < position) {before after : Log.StoredSlot Value}
    (buffered : window.records[position - window.after - 1]? = some before)
    (located : observed.history[position - 1]? = some after) (changed : before.digest ≠ after.digest)
    (extendsTip : Bool) :
    Recovery.Cursor.decide window.through position extendsTip (overlapMatch window observed position) = .regressed := by
  have mismatch : overlapMatch window observed position = some false := by
    simpa [overlapMatch, within.1, within.2, readable, buffered, located] using changed
  rw [mismatch]
  exact Recovery.Cursor.rewrite_detected_window window.through position extendsTip within.2

private def rawBarrier (digest : Core.Digest) : List (Core.Digest × Log.Kafka.Record (Core.Entry Unit)) :=
  [(digest, .barrier 1)]

private def observedBarrier (digest : Core.Digest) : Log.View (Log.StoredSlot Unit) :=
  ⟨Log.storedSlots (rawBarrier digest), 0, Nat.zero_le _⟩

theorem an_inert_barrier_rewrite_is_still_detected :
    let original := observedBarrier (Vector.replicate 32 0)
    let observed := observedBarrier (Vector.replicate 32 1)
    let window : Log.Page original := ⟨0, 1, Nat.le_refl _, Nat.zero_le _, by decide_cbv⟩
    (original.history.map Log.StoredSlot.entry) = (observed.history.map Log.StoredSlot.entry) ∧
      Recovery.Cursor.decide 1 1 true (overlapMatch window observed 1) = .regressed := by
  constructor <;> cbv

section RecordedTime

open Core.History.Time

private theorem completed_times_increase {lead : Option Nat} {previous last : Option Int}
    {requests : List TimeReq} {times : List Int} (completed : Completed lead previous requests times last) :
    times.Pairwise (· < ·) := by
  cases completed with
  | none _ => simp
  | @next old rest times tail chosen outcome req selected following =>
    have traced := completed_prefix_can_seed_replay following []
    simp only [List.append_nil, trace] at traced
    rw [← traced]
    exact trace_strict lead chosen rest

/-- Recorded time order follows the native assignments for the effective batches. -/
theorem recorded_batches_increase {Value : Type} (slots : List (Log.StoredSlot Value))
    {lead : Option Nat} {requests : List TimeReq} {last : Option Int}
    (completed : Completed lead none requests ((Log.recordedBatches slots).map Core.Batch.t_c) last) :
    Log.OrderedTime slots := by
  exact List.pairwise_map.mp (completed_times_increase completed)

end RecordedTime

end RTDB.System.Execution
