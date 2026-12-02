import RTDB.Core.Temporal.Ref

namespace RTDB.Repr.Temporal

open RTDB.Core (Span tMin)
open RTDB.Core.Temporal (Event Row canonicalCeiling canonicalCeiling_normal rowsFor)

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

private def ceilingRange (segment : Span × Int) : RecencyRange :=
  ⟨segment.1.lo, segment.1.hi, segment.2⟩

def ceilingRanges (valid : Span) (later : List (Event Key Value)) : List RecencyRange :=
  ((canonicalCeiling valid later).map ceilingRange).reverse

theorem ceilingRanges_ordered (valid : Span) (later : List (Event Key Value)) :
    (ceilingRanges valid later).Pairwise (fun right left => left.validTo ≤ right.validFrom) := by
  rw [ceilingRanges, List.pairwise_reverse]
  exact (canonicalCeiling_normal valid later).1.map ceilingRange (fun _ _ ordered => ordered.1)

def ceilingRecency (valid : Span) (later : List (Event Key Value)) : Int :=
  earlyRecency (ceilingRanges valid later) tMin

theorem canonical_row_recency {event : Event Key Value} {value : Value} {valid : Span}
    {later : List (Event Key Value)} {row : Row Key Value}
    (operation : event.op = .put value valid) (present : row ∈ rowsFor event later) :
    min row.valid.hi row.system.hi ≤ ceilingRecency valid later := by
  rw [rowsFor, operation] at present
  obtain ⟨⟨segment, time⟩, included, kept⟩ := List.mem_filterMap.mp present
  simp only [Option.ite_none_right_eq_some, Option.some.injEq] at kept
  obtain ⟨_, rfl⟩ := kept
  have rangePresent : ceilingRange (segment, time) ∈ ceilingRanges valid later := by
    rw [ceilingRanges, List.mem_reverse]
    exact List.mem_map_of_mem included
  rw [ceilingRecency, ordered_recency_shortcut_refines_full_fold _ _ (ceilingRanges_ordered valid later)]
  exact recency_bound _ _ rangePresent

theorem recency_excludes_a_common_point {row : Row Key Value} {valid system : Span}
    (bounded : min row.valid.hi row.system.hi ≤ recency)
    (outside : recency ≤ min valid.lo system.lo) :
    ¬ ∃ v s, valid.mem v ∧ system.mem s ∧ row.valid.mem v ∧ row.system.mem s := by
  rintro ⟨v, s, validPoint, systemPoint, rowValid, rowSystem⟩
  obtain ⟨validLo, _⟩ := validPoint
  obtain ⟨systemLo, _⟩ := systemPoint
  obtain ⟨_, validHi⟩ := rowValid
  obtain ⟨_, systemHi⟩ := rowSystem
  have vBound := Int.le_trans outside (Int.min_le_left _ _)
  have sBound := Int.le_trans outside (Int.min_le_right _ _)
  have tooSmall : recency < min row.valid.hi row.system.hi := Int.lt_min.mpr
    ⟨Int.lt_of_le_of_lt (Int.le_trans vBound validLo) validHi,
      Int.lt_of_le_of_lt (Int.le_trans sBound systemLo) systemHi⟩
  exact Int.not_lt.mpr bounded tooSmall

end RTDB.Repr.Temporal
