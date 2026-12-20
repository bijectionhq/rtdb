import RTDB.Core.Temporal.Span

namespace RTDB.Core.Temporal.Segments

def adjacentCells (bounds : List Int) : List Span :=
  (bounds.zip bounds.tail).filterMap fun (lo, hi) =>
    if lo < hi then some ⟨lo, hi⟩ else none

private theorem adjacentCells_cons_cons (first second : Int) (remaining : List Int) :
    adjacentCells (first :: second :: remaining) =
      if first < second then ⟨first, second⟩ :: adjacentCells (second :: remaining)
      else adjacentCells (second :: remaining) := by
  by_cases proper : first < second <;> simp [adjacentCells, proper]

theorem adjacentCellShape {bounds : List Int} {span : Span}
    (member : span ∈ adjacentCells bounds) : span.lo ∈ bounds ∧ span.hi ∈ bounds ∧ span.lo < span.hi := by
  induction bounds with
  | nil => simp [adjacentCells] at member
  | cons first rest ih =>
    cases rest with
    | nil => simp [adjacentCells] at member
    | cons second remaining =>
      rw [adjacentCells_cons_cons] at member
      by_cases proper : first < second
      · simp only [proper, ite_true, List.mem_cons] at member
        rcases member with rfl | later
        · exact ⟨by simp, by simp, proper⟩
        · obtain ⟨left, right, spanProper⟩ := ih later
          exact ⟨List.mem_cons_of_mem _ left, List.mem_cons_of_mem _ right, spanProper⟩
      · obtain ⟨left, right, spanProper⟩ := ih (by simpa [proper] using member)
        exact ⟨List.mem_cons_of_mem _ left, List.mem_cons_of_mem _ right, spanProper⟩

theorem adjacentCellsOrdered (bounds : List Int) (ordered : bounds.Pairwise (· ≤ ·)) :
    (adjacentCells bounds).Pairwise (fun left right => left.hi ≤ right.lo) := by
  induction bounds with
  | nil => exact List.Pairwise.nil
  | cons first rest ih =>
    cases rest with
    | nil => exact List.Pairwise.nil
    | cons second remaining =>
      have monotone := (List.pairwise_cons.mp ordered).2
      have following := ih monotone
      rw [adjacentCells_cons_cons]
      by_cases proper : first < second
      · have startsAfter (span : Span) (member : span ∈ adjacentCells (second :: remaining)) :
            second ≤ span.lo := by
          have start := (adjacentCellShape member).1
          rcases List.mem_cons.mp start with equal | after
          · simp [equal]
          · exact (List.pairwise_cons.mp monotone).1 _ after
        have joined : ((⟨first, second⟩ : Span) :: adjacentCells (second :: remaining)).Pairwise
            (fun left right => left.hi ≤ right.lo) := List.pairwise_cons.mpr ⟨startsAfter, following⟩
        simpa [proper] using joined
      · simpa [proper] using following

theorem boundsOrdered (bounds : List Int) : bounds.mergeSort.Pairwise (· ≤ ·) := by
  have transitive (a b c : Int) (ab : decide (a ≤ b) = true) (bc : decide (b ≤ c) = true) :
      decide (a ≤ c) = true := by
    simp only [decide_eq_true_eq] at *
    omega
  have total (a b : Int) : (decide (a ≤ b) || decide (b ≤ a)) = true := by
    simp only [Bool.or_eq_true, decide_eq_true_eq]
    omega
  exact (List.pairwise_mergeSort transitive total _).imp (fun h => of_decide_eq_true h)

theorem adjacentCellCovers (point : Int) (bounds : List Int) (ordered : bounds.Pairwise (· ≤ ·))
    (lower : ∃ start ∈ bounds, start ≤ point) (upper : ∃ stop ∈ bounds, point < stop) :
    ∃ span ∈ adjacentCells bounds, span.mem point := by
  induction bounds with
  | nil => simp at lower
  | cons first rest ih =>
    obtain ⟨start, startIn, starts⟩ := lower
    obtain ⟨stop, stopIn, ends⟩ := upper
    have firstStart : first ≤ point := by
      rcases List.mem_cons.mp startIn with rfl | later
      · exact starts
      · exact Int.le_trans ((List.pairwise_cons.mp ordered).1 _ later) starts
    have laterEnd : stop ∈ rest := by
      rcases List.mem_cons.mp stopIn with rfl | later
      · exact False.elim (Int.not_lt.mpr firstStart ends)
      · exact later
    cases rest with
    | nil => simp at laterEnd
    | cons second remaining =>
      rw [adjacentCells_cons_cons]
      by_cases pointBefore : point < second
      · have proper := Int.lt_of_le_of_lt firstStart pointBefore
        exact ⟨⟨first, second⟩, by simp [proper], firstStart, pointBefore⟩
      · have nextStart := Int.not_lt.mp pointBefore
        obtain ⟨cell, member, inside⟩ := ih (List.pairwise_cons.mp ordered).2
          ⟨second, List.mem_cons_self, nextStart⟩ ⟨stop, laterEnd, ends⟩
        exact ⟨cell, by split <;> simp [member], inside⟩

theorem adjacentCellExcludesInterior {bounds : List Int} {span : Span} {endpoint : Int}
    (ordered : bounds.Pairwise (· ≤ ·)) (member : span ∈ adjacentCells bounds)
    (isBound : endpoint ∈ bounds) : endpoint ≤ span.lo ∨ span.hi ≤ endpoint := by
  induction bounds with
  | nil => simp [adjacentCells] at member
  | cons first rest ih =>
    cases rest with
    | nil => simp [adjacentCells] at member
    | cons second remaining =>
      have tailOrder := (List.pairwise_cons.mp ordered).2
      have inTail (tailMember : span ∈ adjacentCells (second :: remaining)) :
          endpoint ≤ span.lo ∨ span.hi ≤ endpoint := by
        rcases List.mem_cons.mp isBound with rfl | after
        · exact Or.inl ((List.pairwise_cons.mp ordered).1 _ (adjacentCellShape tailMember).1)
        · exact ih tailOrder tailMember after
      rw [adjacentCells_cons_cons] at member
      by_cases proper : first < second
      · simp only [proper, ite_true, List.mem_cons] at member
        rcases member with rfl | tailMember
        · rcases List.mem_cons.mp isBound with rfl | after
          · exact Or.inl (Int.le_refl _)
          · rcases List.mem_cons.mp after with rfl | afterSecond
            · exact Or.inr (Int.le_refl _)
            · exact Or.inr ((List.pairwise_cons.mp tailOrder).1 _ afterSecond)
        · exact inTail tailMember
      · exact inTail (by simpa [proper] using member)

def coalesce : List (Span × Int) → List (Span × Int)
  | [] => []
  | (valid, ceiling) :: rest =>
    match coalesce rest with
    | (next, nextUntil) :: remaining =>
      if ceiling == nextUntil && valid.hi == next.lo then
        (⟨valid.lo, next.hi⟩, ceiling) :: remaining
      else
        (valid, ceiling) :: (next, nextUntil) :: remaining
    | [] => [(valid, ceiling)]

private theorem coalesceHead (first : Span × Int) (rest : List (Span × Int)) :
    ∃ head tail, coalesce (first :: rest) = head :: tail ∧ head.1.lo = first.1.lo := by
  rcases first with ⟨span, ceiling⟩
  cases nextEq : coalesce rest with
  | nil => exact ⟨(span, ceiling), [], by simp [coalesce, nextEq], rfl⟩
  | cons next remaining =>
    rcases next with ⟨nextSpan, nextCeiling⟩
    by_cases merge : ceiling == nextCeiling && span.hi == nextSpan.lo
    · exact ⟨(⟨span.lo, nextSpan.hi⟩, ceiling), remaining, by simp [coalesce, nextEq, merge], rfl⟩
    · exact ⟨(span, ceiling), (nextSpan, nextCeiling) :: remaining, by simp [coalesce, nextEq, merge], rfl⟩

private def separate (left right : Span × Int) : Prop :=
  left.1.hi ≤ right.1.lo ∧ (left.1.hi = right.1.lo → left.2 ≠ right.2)

theorem coalesceNormal (cells : List (Span × Int))
    (ordered : cells.Pairwise (fun left right => left.1.hi ≤ right.1.lo))
    (proper : ∀ cell ∈ cells, cell.1.lo < cell.1.hi) :
    (coalesce cells).Pairwise separate ∧ ∀ cell ∈ coalesce cells, cell.1.lo < cell.1.hi := by
  induction cells with
  | nil => simp [coalesce]
  | cons first rest ih =>
    rcases first with ⟨span, ceiling⟩
    have spanProper : span.lo < span.hi := proper (span, ceiling) (by simp)
    rw [List.pairwise_cons] at ordered
    obtain ⟨tailNormal, tailProper⟩ := ih ordered.2 (fun cell member =>
      proper cell (List.mem_cons_of_mem _ member))
    cases rest with
    | nil => simpa [coalesce] using spanProper
    | cons second remaining =>
      obtain ⟨next, tail, coalescedTail, sameStart⟩ := coalesceHead second remaining
      rcases next with ⟨nextSpan, nextCeiling⟩
      have joins : span.hi ≤ nextSpan.lo := by
        change nextSpan.lo = second.1.lo at sameStart
        rw [sameStart]
        exact ordered.1 second (by simp)
      rw [coalescedTail, List.pairwise_cons] at tailNormal
      rw [coalescedTail] at tailProper
      have nextProper : nextSpan.lo < nextSpan.hi := tailProper (nextSpan, nextCeiling) (by simp)
      rw [coalesce, coalescedTail]
      by_cases merge : ceiling == nextCeiling && span.hi == nextSpan.lo
      · have mergeEq : ceiling = nextCeiling ∧ span.hi = nextSpan.lo := by simpa using merge
        simp only [merge, ite_true, List.pairwise_cons]
        refine ⟨⟨?_, tailNormal.2⟩, ?_⟩
        · intro cell member
          simpa [separate, mergeEq.1] using tailNormal.1 cell member
        · intro cell member
          rcases List.mem_cons.mp member with rfl | inTail
          · change span.lo < nextSpan.hi
            exact Int.lt_trans spanProper (Int.lt_of_le_of_lt joins nextProper)
          · exact tailProper cell (List.mem_cons_of_mem _ inTail)
      · simp only [merge, Bool.false_eq_true, ite_false, List.pairwise_cons]
        refine ⟨⟨?_, tailNormal⟩, ?_⟩
        · intro cell member
          rcases List.mem_cons.mp member with rfl | inTail
          · refine ⟨joins, ?_⟩
            intro sameBoundary sameCeiling
            exact merge (by simpa using And.intro sameCeiling sameBoundary)
          · have after : nextSpan.hi ≤ cell.1.lo := (tailNormal.1 cell inTail).1
            change span.hi ≤ cell.1.lo ∧ (span.hi = cell.1.lo → ceiling ≠ cell.2)
            have gap := Int.lt_of_le_of_lt joins (Int.lt_of_lt_of_le nextProper after)
            exact ⟨Int.le_of_lt gap, fun sameBoundary => False.elim ((Int.ne_of_lt gap) sameBoundary)⟩
        · intro cell member
          rcases List.mem_cons.mp member with rfl | inTail
          · exact spanProper
          · exact tailProper cell inTail

def covered (point ceiling : Int) (segments : List (Span × Int)) : Prop :=
  ∃ span, (span, ceiling) ∈ segments ∧ span.mem point

private theorem covered_cons (point target : Int) (head : Span × Int) (rest : List (Span × Int)) :
    covered point target (head :: rest) ↔
      (head.2 = target ∧ head.1.mem point) ∨ covered point target rest := by
  rcases head with ⟨span, ceiling⟩
  simp only [covered, List.mem_cons, Prod.mk.injEq]
  constructor
  · rintro ⟨found, ⟨rfl, rfl⟩ | member, inside⟩
    · exact Or.inl ⟨rfl, inside⟩
    · exact Or.inr ⟨found, member, inside⟩
  · rintro (⟨rfl, inside⟩ | ⟨found, member, inside⟩)
    · exact ⟨span, Or.inl ⟨rfl, rfl⟩, inside⟩
    · exact ⟨found, Or.inr member, inside⟩

theorem coalesceCovered (cells : List (Span × Int))
    (ordered : cells.Pairwise (fun left right => left.1.hi ≤ right.1.lo))
    (proper : ∀ cell ∈ cells, cell.1.lo < cell.1.hi) (point target : Int) :
    covered point target (coalesce cells) ↔ covered point target cells := by
  induction cells with
  | nil => rfl
  | cons first rest ih =>
    rcases first with ⟨span, ceiling⟩
    have spanProper : span.lo < span.hi := proper (span, ceiling) (by simp)
    have tailOrdered := (List.pairwise_cons.mp ordered).2
    have tailProper (cell : Span × Int) (member : cell ∈ rest) : cell.1.lo < cell.1.hi :=
      proper cell (List.mem_cons_of_mem _ member)
    have tailCoverage := ih tailOrdered tailProper
    rw [coalesce, covered_cons point target (span, ceiling) rest, ← tailCoverage]
    cases coalescedTail : coalesce rest with
    | nil => exact covered_cons point target (span, ceiling) []
    | cons next tail =>
      rcases next with ⟨nextSpan, nextCeiling⟩
      by_cases merge : ceiling == nextCeiling && span.hi == nextSpan.lo
      · have mergeEq : ceiling = nextCeiling ∧ span.hi = nextSpan.lo := by simpa using merge
        have nextProper : nextSpan.lo < nextSpan.hi :=
          (coalesceNormal rest tailOrdered tailProper).2 (nextSpan, nextCeiling) (by simp [coalescedTail])
        have membership := Span.adjacent span.lo span.hi nextSpan.hi point
          ⟨Int.le_of_lt spanProper, Int.le_of_lt (mergeEq.2 ▸ nextProper)⟩
        have leftSpan : (⟨span.lo, span.hi⟩ : Span) = span := by cases span; rfl
        have rightSpan : (⟨span.hi, nextSpan.hi⟩ : Span) = nextSpan := by
          rw [mergeEq.2]
        simp only [merge, ite_true, covered_cons]
        rw [membership, leftSpan, rightSpan, mergeEq.1]
        constructor
        · rintro (⟨eq, inside | inside⟩ | remaining)
          · exact Or.inl ⟨eq, inside⟩
          · exact Or.inr (Or.inl ⟨eq, inside⟩)
          · exact Or.inr (Or.inr remaining)
        · rintro (⟨eq, inside⟩ | ⟨eq, inside⟩ | remaining)
          · exact Or.inl ⟨eq, Or.inl inside⟩
          · exact Or.inl ⟨eq, Or.inr inside⟩
          · exact Or.inr remaining
      · simp only [merge, Bool.false_eq_true, ite_false, covered_cons]

theorem adjacentCells_sound (bounds : List Int) (ordered : bounds.Pairwise (· ≤ ·)) (p : Int) :
    (∃ cell ∈ adjacentCells bounds, cell.mem p) ↔
      (∃ a ∈ bounds, a ≤ p) ∧ (∃ b ∈ bounds, p < b) := by
  constructor
  · rintro ⟨cell, inCells, lo, hi⟩
    obtain ⟨left, right, _⟩ := adjacentCellShape inCells
    exact ⟨⟨_, left, lo⟩, ⟨_, right, hi⟩⟩
  · exact fun ⟨lo, hi⟩ => adjacentCellCovers p bounds ordered lo hi

theorem coalesce_sound (cells : List (Span × Int))
    (ordered : cells.Pairwise (fun left right => left.1.hi ≤ right.1.lo))
    (proper : ∀ cell ∈ cells, cell.1.lo < cell.1.hi) :
    (∀ p t, covered p t (coalesce cells) ↔ covered p t cells) ∧
    (coalesce cells).Pairwise (fun a b => a.1.hi ≤ b.1.lo ∧ (a.1.hi = b.1.lo → a.2 ≠ b.2)) :=
  ⟨coalesceCovered cells ordered proper, (coalesceNormal cells ordered proper).1⟩

end RTDB.Core.Temporal.Segments
