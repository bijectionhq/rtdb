import RTDB.Core.Temporal.Span

namespace RTDB.Repr.Temporal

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

theorem full_recency_covers_prior (ranges : List RecencyRange) (prior : Int) :
    prior ≤ fullRecency ranges prior := by
  induction ranges generalizing prior with
  | nil => exact Int.le_refl _
  | cons span remaining ih =>
    exact Int.le_trans (Int.le_max_left _ _) (ih (extendBound prior span))

theorem recency_bound (ranges : List RecencyRange) (prior : Int)
    (present : span ∈ ranges) : min span.validTo span.systemTo ≤ fullRecency ranges prior := by
  induction ranges generalizing prior with
  | nil => simp at present
  | cons first remaining ih =>
    rcases List.mem_cons.mp present with rfl | rest
    · exact Int.le_trans (Int.le_max_right _ _) (full_recency_covers_prior remaining _)
    · exact ih (extendBound prior first) rest

end RTDB.Repr.Temporal
