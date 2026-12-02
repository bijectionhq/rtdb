import Std

/-!
| Port source | Theorem mapping |
| --- | --- |
| `verification/lean/History.lean` | `bounded_valid_ends_cannot_raise_recency` and `ordered_recency_shortcut_refines_full_fold` keep their names under `RTDB.Repr.Recency`. |
-/

namespace RTDB.Repr.Recency

structure RecencyRange where
  validFrom : Int
  validTo : Int
  systemTo : Int

def extendBound (prior : Int) (span : RecencyRange) : Int :=
  max prior (min span.validTo span.systemTo)

def fullRecency : List RecencyRange → Int → Int
  | [], prior => prior
  | span :: tail, prior => fullRecency tail (extendBound prior span)

def earlyRecency : List RecencyRange → Int → Int
  | [], prior => prior
  | span :: tail, prior =>
    let bound := extendBound prior span
    if span.validFrom ≤ bound then bound else earlyRecency tail bound

theorem bounded_valid_ends_cannot_raise_recency (ranges : List RecencyRange)
    (bound : Int) (bounded : ∀ span ∈ ranges, span.validTo ≤ bound) :
    fullRecency ranges bound = bound := by
  induction ranges with
  | nil => rfl
  | cons span tail ih =>
    have canKeep := bounded span (by simp)
    have same : extendBound bound span = bound := by
      unfold extendBound
      omega
    simp [fullRecency, same, ih (fun item member => bounded item (List.mem_cons_of_mem span member))]

theorem ordered_recency_shortcut_refines_full_fold (ranges : List RecencyRange) (prior : Int)
    (ordered : ranges.Pairwise (fun later earlier => earlier.validTo ≤ later.validFrom)) :
    earlyRecency ranges prior = fullRecency ranges prior := by
  induction ranges generalizing prior with
  | nil => rfl
  | cons span tail ih =>
    rw [List.pairwise_cons] at ordered
    by_cases stop : span.validFrom ≤ extendBound prior span
    · have earlier : ∀ item ∈ tail, item.validTo ≤ extendBound prior span :=
        fun item member => by
          have adjacent := ordered.1 item member
          omega
      simp [earlyRecency, fullRecency, stop, bounded_valid_ends_cannot_raise_recency tail _ earlier]
    · simp [earlyRecency, fullRecency, stop, ih _ ordered.2]

theorem extend_bound_monotone {prior next : Int} {old new : RecencyRange}
    (prior_le : next ≤ prior) (valid_le : new.validTo ≤ old.validTo)
    (system_le : new.systemTo ≤ old.systemTo) :
    extendBound next new ≤ extendBound prior old := by
  unfold extendBound
  omega

theorem recency_upper_forever (old : List RecencyRange) (update : RecencyRange → RecencyRange)
    (prior next : Int) (prior_le : next ≤ prior)
    (valid_le : ∀ cell ∈ old, (update cell).validTo ≤ cell.validTo)
    (system_le : ∀ cell ∈ old, (update cell).systemTo ≤ cell.systemTo) :
    fullRecency (old.map update) next ≤ fullRecency old prior := by
  induction old generalizing prior next with
  | nil => exact prior_le
  | cons cell rest ih =>
    simp only [List.map_cons, fullRecency]
    exact ih _ _
      (extend_bound_monotone prior_le (valid_le cell (by simp)) (system_le cell (by simp)))
      (fun r mem => valid_le r (by simp [mem]))
      (fun r mem => system_le r (by simp [mem]))

theorem recency_prune_sound_at_cut {validLower systemLower trueRecency recordedRecency : Int}
    (covered : trueRecency ≤ recordedRecency)
    (below : recordedRecency ≤ min validLower systemLower) :
    ¬ min validLower systemLower < trueRecency := by
  omega

def jobCeiling (time : Nat → Int) (later : List Nat) (top : Int) : Int :=
  later.foldl (fun ceiling position => min ceiling (time position)) top

private theorem job_ceiling_above_all (time : Nat → Int) (later : List Nat) (system top : Int)
    (finite : system < top) (above : ∀ position ∈ later, system < time position) :
    system < jobCeiling time later top := by
  induction later generalizing top with
  | nil => exact finite
  | cons position rest ih =>
    have abovePoint := above position (by simp)
    exact ih _ (Int.lt_min.mpr ⟨finite, abovePoint⟩)
      (fun p member => above p (List.mem_cons_of_mem _ member))

theorem ceiling_above_visible_point (time : Nat → Int) (later : List Nat) (cut : Nat)
    (system top : Int) (future : ∀ position ∈ later, cut < position → time cut < time position)
    (clamped : system ≤ time cut) (finite : system < top)
    (visible : ∀ position ∈ later, position ≤ cut → system < time position) :
    system < jobCeiling time later top := by
  apply job_ceiling_above_all time later system top finite
  intro position member
  by_cases admitted : position ≤ cut
  · exact visible position member admitted
  · exact Int.lt_of_le_of_lt clamped (future position member (Nat.lt_of_not_ge admitted))

theorem recency_at_cut_below_job_head (time : Nat → Int) (later : List Nat) (cut : Nat)
    (validLower systemLower valid system validEnd top recency : Int)
    (future : ∀ position ∈ later, cut < position → time cut < time position) (clamped : system ≤ time cut)
    (finite : system < top) (visible : ∀ position ∈ later, position ≤ cut → system < time position)
    (validCell : valid < validEnd) (validInWindow : validLower ≤ valid) (systemInWindow : systemLower ≤ system)
    (coversCell : min validEnd (jobCeiling time later top) ≤ recency) :
    min validLower systemLower < recency := by
  have ceiling := ceiling_above_visible_point time later cut system top future clamped finite visible
  omega

theorem tied_time_prune_loses_row :
    let time : Nat → Int := fun _ => 10
    let cut := 1
    let later := [2]
    (∀ position ∈ later, cut < position) ∧
      min (30 : Int) (jobCeiling time later 100) ≤ min 10 10 := by
  decide

#print axioms bounded_valid_ends_cannot_raise_recency
#print axioms ordered_recency_shortcut_refines_full_fold
#print axioms extend_bound_monotone
#print axioms recency_upper_forever
#print axioms recency_prune_sound_at_cut
#print axioms job_ceiling_above_all
#print axioms ceiling_above_visible_point
#print axioms recency_at_cut_below_job_head
#print axioms tied_time_prune_loses_row

end RTDB.Repr.Recency
