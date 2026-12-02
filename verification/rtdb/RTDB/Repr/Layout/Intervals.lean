import RTDB.Repr.Events

/-!
| Port source | Theorem mapping |
| --- | --- |
| `verification/lean/CompactionIntervals.lean` | `RTDB.CompactionIntervals.<name>` → `RTDB.Repr.Layout.Intervals.<name>` for each theorem below. |
-/

namespace RTDB.Repr.Layout.Intervals

/-- The candidate portions of an older write on either side of a newer interval. -/
def subtract (span blocker : Span) : List Span :=
  [⟨span.lower, min span.upper blocker.lower⟩, ⟨max span.lower blocker.upper, span.upper⟩].filter
    (fun piece => decide (piece.lower < piece.upper))

theorem subtraction_preserves_exactly_uncovered_points (span blocker : Span) (valid : Int) :
    (∃ piece ∈ subtract span blocker, piece.contains valid) ↔
      span.contains valid ∧ ¬ blocker.contains valid := by
  simp only [subtract, List.mem_filter, List.mem_cons, List.not_mem_nil, or_false,
    decide_eq_true_eq]
  constructor
  · rintro ⟨piece, ⟨which, _⟩, inside⟩
    rcases which with rfl | rfl <;> simp [Span.contains] at * <;> omega
  · rintro ⟨inside, outside⟩
    simp [Span.contains] at inside outside
    by_cases before : valid < blocker.lower
    · refine ⟨_, ⟨Or.inl rfl, ?_⟩, ?_⟩ <;> simp [Span.contains] <;> omega
    · refine ⟨_, ⟨Or.inr rfl, ?_⟩, ?_⟩ <;> simp [Span.contains] <;> omega

theorem opposing_fragments_are_ordered (span blocker : Span) (ordered : blocker.lower ≤ blocker.upper) :
    (subtract span blocker).Pairwise (fun left right => left.upper ≤ right.lower) := by
  apply List.Pairwise.filter
  simp
  omega

def clip (span : Span) : List Span → List Span
  | [] => [span]
  | blocker :: newer => (subtract span blocker).flatMap (fun piece => clip piece newer)

theorem clipping_preserves_exactly_uncovered_points (span : Span) (blockers : List Span) (valid : Int) :
    (∃ piece ∈ clip span blockers, piece.contains valid) ↔
      span.contains valid ∧ (∀ blocker ∈ blockers, ¬ blocker.contains valid) := by
  induction blockers generalizing span with
  | nil => simp [clip]
  | cons first rest ih =>
    rw [List.forall_mem_cons]
    constructor
    · rintro ⟨piece, member, inside⟩
      obtain ⟨prior, present, survives⟩ := List.mem_flatMap.mp member
      obtain ⟨held, unobscured⟩ := (ih prior).mp ⟨piece, survives, inside⟩
      obtain ⟨original, before⟩ := (subtraction_preserves_exactly_uncovered_points span first valid).mp ⟨prior, present, held⟩
      exact ⟨original, before, unobscured⟩
    · rintro ⟨original, before, unobscured⟩
      obtain ⟨prior, present, held⟩ := (subtraction_preserves_exactly_uncovered_points span first valid).mpr ⟨original, before⟩
      obtain ⟨piece, survives, inside⟩ := (ih prior).mpr ⟨held, unobscured⟩
      exact ⟨piece, List.mem_flatMap.mpr ⟨prior, present, survives⟩, inside⟩

theorem subtraction_keeps_endpoints_within_input (span blocker piece : Span)
    (member : piece ∈ subtract span blocker) :
    span.lower ≤ piece.lower ∧ piece.upper ≤ span.upper := by
  simp only [subtract, List.mem_filter, List.mem_cons, List.not_mem_nil, or_false,
    decide_eq_true_eq] at member
  rcases member.1 with rfl | rfl <;> simp <;> omega

theorem clipping_keeps_endpoints_within_input (span piece : Span) (blockers : List Span)
    (member : piece ∈ clip span blockers) :
    span.lower ≤ piece.lower ∧ piece.upper ≤ span.upper := by
  induction blockers generalizing span with
  | nil =>
    have same : piece = span := by simpa [clip] using member
    simp [same]
  | cons first rest ih =>
    obtain ⟨prior, present, survives⟩ := List.mem_flatMap.mp member
    obtain ⟨before, after⟩ := subtraction_keeps_endpoints_within_input span first prior present
    obtain ⟨lower, upper⟩ := ih prior survives
    exact ⟨Int.le_trans before lower, Int.le_trans upper after⟩

theorem clipping_keeps_nonempty_fragments (span : Span) (blockers : List Span)
    (nonempty : span.lower < span.upper) {piece : Span} (member : piece ∈ clip span blockers) :
    piece.lower < piece.upper := by
  induction blockers generalizing span with
  | nil =>
    have same : piece = span := by simpa [clip] using member
    exact same.symm ▸ nonempty
  | cons first rest smaller =>
    obtain ⟨prior, present, retained⟩ := List.mem_flatMap.mp member
    have priorNonempty := of_decide_eq_true (List.mem_filter.mp present).2
    exact smaller prior priorNonempty retained

theorem clipping_produces_ordered_disjoint_fragments (span : Span) (blockers : List Span)
    (wellFormed : ∀ blocker ∈ blockers, blocker.lower ≤ blocker.upper) :
    (clip span blockers).Pairwise (fun left right => left.upper ≤ right.lower) := by
  induction blockers generalizing span with
  | nil => simp [clip]
  | cons first rest ih =>
    simp only [clip, List.pairwise_flatMap]
    refine ⟨fun piece _ => ih piece (fun other held => wellFormed other (List.mem_cons_of_mem _ held)), ?_⟩
    apply (opposing_fragments_are_ordered span first (wellFormed first (by simp))).imp
    intro left right separate x fromLeft y fromRight
    have upper := (clipping_keeps_endpoints_within_input left x rest fromLeft).2
    have lower := (clipping_keeps_endpoints_within_input right y rest fromRight).1
    exact Int.le_trans upper (Int.le_trans separate lower)

#print axioms subtraction_preserves_exactly_uncovered_points
#print axioms opposing_fragments_are_ordered
#print axioms clipping_preserves_exactly_uncovered_points

#print axioms clipping_produces_ordered_disjoint_fragments


#print axioms subtraction_keeps_endpoints_within_input
#print axioms clipping_keeps_endpoints_within_input
#print axioms clipping_keeps_nonempty_fragments

end RTDB.Repr.Layout.Intervals
