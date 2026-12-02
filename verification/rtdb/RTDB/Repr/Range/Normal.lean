import RTDB.Core.Temporal.Span

namespace RTDB.Repr.Range

abbrev Segment := RTDB.Core.Span × Int

def covered (valid ceiling : Int) (segments : List Segment) : Prop :=
  ∃ span, (span, ceiling) ∈ segments ∧ span.mem valid

def Separate (left right : Segment) : Prop :=
  left.1.hi ≤ right.1.lo ∧ (left.1.hi = right.1.lo → left.2 ≠ right.2)

def Canonical (segments : List Segment) : Prop :=
  segments.Pairwise Separate ∧ ∀ segment ∈ segments, segment.1.lo < segment.1.hi

private theorem covered_cons (valid label : Int) (first : Segment) (rest : List Segment) :
    covered valid label (first :: rest) ↔
      (first.2 = label ∧ first.1.mem valid) ∨ covered valid label rest := by
  cases first with
  | mk span ceiling =>
    simp only [covered, List.mem_cons, Prod.mk.injEq]
    constructor
    · rintro ⟨_, ⟨rfl, rfl⟩ | present, inside⟩
      · exact Or.inl ⟨rfl, inside⟩
      · exact Or.inr ⟨_, present, inside⟩
    · rintro (⟨rfl, inside⟩ | ⟨span, present, inside⟩)
      · exact ⟨_, Or.inl ⟨rfl, rfl⟩, inside⟩
      · exact ⟨span, Or.inr present, inside⟩

private theorem canonical_head {first : Segment} {rest : List Segment}
    (valid : Canonical (first :: rest)) : first.1.lo < first.1.hi := valid.2 first (by simp)

private theorem canonical_tail {first : Segment} {rest : List Segment}
    (valid : Canonical (first :: rest)) : Canonical rest :=
  ⟨(List.pairwise_cons.mp valid.1).2, fun _ member => valid.2 _ (List.mem_cons_of_mem _ member)⟩

private theorem first_before_coverage {first : Segment} {rest : List Segment}
    (canonical : Canonical (first :: rest)) (coveredAt : covered valid label (first :: rest)) :
    first.1.lo ≤ valid := by
  rcases (covered_cons valid label first rest).mp coveredAt with ⟨_, head⟩ | ⟨span, member, inside⟩
  · exact head.1
  · have ordered := ((List.pairwise_cons.mp canonical.1).1 _ member).1
    exact Int.le_trans (Int.le_of_lt (canonical_head canonical)) (Int.le_trans ordered inside.1)

private theorem first_has_its_label {first : Segment} {rest : List Segment}
    (canonical : Canonical (first :: rest)) (coveredAt : covered first.1.lo label (first :: rest)) :
    first.2 = label := by
  rcases (covered_cons first.1.lo label first rest).mp coveredAt with ⟨same, _⟩ | ⟨span, member, inside⟩
  · exact same
  · have ordered := ((List.pairwise_cons.mp canonical.1).1 _ member).1
    exact False.elim (Int.not_lt.mpr (Int.le_trans ordered inside.1) (canonical_head canonical))

private theorem first_ends_at_label_boundary {first : Segment} {rest : List Segment}
    (canonical : Canonical (first :: rest)) : ¬ covered first.1.hi first.2 (first :: rest) := by
  intro coverage
  rcases (covered_cons first.1.hi first.2 first rest).mp coverage with ⟨_, inside⟩ | ⟨span, member, inside⟩
  · exact RTDB.Core.Span.half_open first.1 inside
  · obtain ⟨before, different⟩ := (List.pairwise_cons.mp canonical.1).1 _ member
    exact different (Int.le_antisymm before inside.1) rfl

private theorem first_start_covered {first : Segment} {rest : List Segment}
    (canonical : Canonical (first :: rest)) : covered first.1.lo first.2 (first :: rest) :=
  (covered_cons first.1.lo first.2 first rest).mpr (Or.inl ⟨rfl, Int.le_refl _, canonical_head canonical⟩)

private theorem heads_equal {first second : Segment} {left right : List Segment}
    (leftNormal : Canonical (first :: left)) (rightNormal : Canonical (second :: right))
    (same : ∀ valid label, covered valid label (first :: left) ↔ covered valid label (second :: right)) :
    first = second := by
  have forward := (same first.1.lo first.2).mp (first_start_covered leftNormal)
  have backward := (same second.1.lo second.2).mpr (first_start_covered rightNormal)
  have starts := Int.le_antisymm (first_before_coverage leftNormal backward)
    (first_before_coverage rightNormal forward)
  have labels := (first_has_its_label rightNormal (starts ▸ forward)).symm
  have leftEnds : second.1.hi ≤ first.1.hi := by
    apply Int.le_of_not_gt
    intro earlier
    have startsBefore : second.1.lo ≤ first.1.hi :=
      starts ▸ Int.le_of_lt (canonical_head leftNormal)
    have inside : second.1.mem first.1.hi := ⟨startsBefore, earlier⟩
    exact first_ends_at_label_boundary leftNormal ((same first.1.hi first.2).mpr
      ((covered_cons first.1.hi first.2 second right).mpr (Or.inl ⟨labels.symm, inside⟩)))
  have rightEnds : first.1.hi ≤ second.1.hi := by
    apply Int.le_of_not_gt
    intro earlier
    have startsBefore : first.1.lo ≤ second.1.hi :=
      starts.symm ▸ Int.le_of_lt (canonical_head rightNormal)
    have inside : first.1.mem second.1.hi := ⟨startsBefore, earlier⟩
    exact first_ends_at_label_boundary rightNormal ((same second.1.hi second.2).mp
      ((covered_cons second.1.hi second.2 first left).mpr (Or.inl ⟨labels, inside⟩)))
  have ends := Int.le_antisymm rightEnds leftEnds
  apply Prod.ext _ labels
  rcases first with ⟨⟨_, _⟩, _⟩
  rcases second with ⟨⟨_, _⟩, _⟩
  cases starts
  cases ends
  rfl

theorem canonical_segments_are_determined_by_coverage (left right : List Segment)
    (leftNormal : Canonical left) (rightNormal : Canonical right)
    (same : ∀ valid label, covered valid label left ↔ covered valid label right) : left = right := by
  induction left generalizing right with
  | nil =>
    cases right with
    | nil => rfl
    | cons first rest =>
      have impossible := (same first.1.lo first.2).mpr (first_start_covered rightNormal)
      simp [covered] at impossible
  | cons first rest smaller =>
    cases right with
    | nil =>
      have impossible := (same first.1.lo first.2).mp (first_start_covered leftNormal)
      simp [covered] at impossible
    | cons second tail =>
      have equal := heads_equal leftNormal rightNormal same
      subst second
      refine congrArg (first :: ·) (smaller tail (canonical_tail leftNormal) (canonical_tail rightNormal) ?_)
      intro valid label
      have forward (src dst : List Segment) (normal : Canonical (first :: src))
          (full : covered valid label (first :: src) → covered valid label (first :: dst))
          (held : covered valid label src) : covered valid label dst := by
        have inFull := full ((covered_cons valid label first src).mpr (Or.inr held))
        rcases (covered_cons valid label first dst).mp inFull with ⟨_, inside⟩ | retained
        · obtain ⟨span, member, coversPoint⟩ := held
          have before := ((List.pairwise_cons.mp normal.1).1 _ member).1
          exact False.elim (Int.not_lt.mpr (Int.le_trans before coversPoint.1) inside.2)
        · exact retained
      exact ⟨forward rest tail leftNormal (same valid label).mp,
        forward tail rest rightNormal (same valid label).mpr⟩

private theorem only_one_ceiling_at_a_valid_point {segments : List Segment}
    (canonical : Canonical segments) {valid left right : Int}
    (leftCovered : covered valid left segments) (rightCovered : covered valid right segments) :
    left = right := by
  induction segments with
  | nil => simp [covered] at leftCovered
  | cons first rest smaller =>
    rcases (covered_cons valid left first rest).mp leftCovered with ⟨leftLabel, inHead⟩ | inLeft <;>
      rcases (covered_cons valid right first rest).mp rightCovered with ⟨rightLabel, inHead'⟩ | inRight
    · exact leftLabel.symm.trans rightLabel
    · obtain ⟨span, member, inside⟩ := inRight
      have after := ((List.pairwise_cons.mp canonical.1).1 _ member).1
      exact False.elim (Int.not_lt.mpr (Int.le_trans after inside.1) inHead.2)
    · obtain ⟨span, member, inside⟩ := inLeft
      have after := ((List.pairwise_cons.mp canonical.1).1 _ member).1
      exact False.elim (Int.not_lt.mpr (Int.le_trans after inside.1) inHead'.2)
    · exact smaller (canonical_tail canonical) inLeft inRight

def presentAt (segments : List Segment) (valid system : Int) : Prop :=
  ∃ ceiling, covered valid ceiling segments ∧ system < ceiling

def CeilingsAtCut (segments : List Segment) (base cap top : Int) : Prop :=
  ∀ valid ceiling, covered valid ceiling segments →
    base < ceiling ∧ ceiling ≤ top ∧ (ceiling < cap ∨ ceiling = top)

private theorem visibility_gives_same_labels {left right : List Segment} {base cap top : Int}
    (leftNormal : Canonical left) (rightNormal : Canonical right) (visible : base < cap)
    (leftAtCut : CeilingsAtCut left base cap top) (rightAtCut : CeilingsAtCut right base cap top)
    (same : ∀ valid system, base ≤ system → system < cap →
      (presentAt left valid system ↔ presentAt right valid system))
    {valid ceiling : Int} (stored : covered valid ceiling left) :
    covered valid ceiling right := by
  obtain ⟨notExpired, _, leftEnd⟩ := leftAtCut valid ceiling stored
  obtain ⟨other, present, afterBase⟩ := (same valid base (Int.le_refl _) visible).mp
    ⟨ceiling, stored, notExpired⟩
  obtain ⟨_, _, rightEnd⟩ := rightAtCut valid other present
  have earlier : ceiling ≤ other := by
    apply Int.le_of_not_gt
    intro late
    have atCut : other < cap := rightEnd.resolve_right (fun topEq =>
      Int.not_lt.mpr (leftAtCut valid ceiling stored).2.1 (topEq ▸ late))
    obtain ⟨next, nextStored, nextLater⟩ := (same valid other (Int.le_of_lt afterBase) atCut).mp
      ⟨ceiling, stored, late⟩
    have equal := only_one_ceiling_at_a_valid_point rightNormal present nextStored
    exact Int.lt_irrefl _ (equal ▸ nextLater)
  have later : other ≤ ceiling := by
    apply Int.le_of_not_gt
    intro late
    have atCut : ceiling < cap := leftEnd.resolve_right (fun topEq =>
      Int.not_lt.mpr (rightAtCut valid other present).2.1 (topEq ▸ late))
    obtain ⟨next, nextStored, nextLater⟩ := (same valid ceiling (Int.le_of_lt notExpired) atCut).mpr
      ⟨other, present, late⟩
    have equal := only_one_ceiling_at_a_valid_point leftNormal stored nextStored
    exact Int.lt_irrefl _ (equal ▸ nextLater)
  exact (Int.le_antisymm earlier later).symm ▸ present

theorem canonical_segments_are_determined_by_admitted_points (left right : List Segment)
    (base cap top : Int) (visible : base < cap) (leftNormal : Canonical left) (rightNormal : Canonical right)
    (leftAtCut : CeilingsAtCut left base cap top) (rightAtCut : CeilingsAtCut right base cap top)
    (same : ∀ valid system, base ≤ system → system < cap →
      (presentAt left valid system ↔ presentAt right valid system)) : left = right := by
  apply canonical_segments_are_determined_by_coverage left right leftNormal rightNormal
  intro valid ceiling
  exact ⟨visibility_gives_same_labels leftNormal rightNormal visible leftAtCut rightAtCut same,
    visibility_gives_same_labels rightNormal leftNormal visible rightAtCut leftAtCut
      (fun v s lower upper => (same v s lower upper).symm)⟩

#print axioms canonical_segments_are_determined_by_coverage
#print axioms canonical_segments_are_determined_by_admitted_points

end RTDB.Repr.Range
