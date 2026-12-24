import Std

/-!
**No shipped code makes these decisions.** The authenticated reclaim ledger is deleted. A collection pass now judges stored
generations in `erasure/src/passes/collection/coverage/certified.rs` (Verus area `generation_gaps`). The files named below are gone.

Authenticated reclaim range certification (`reclaim/src/ledger/history.rs` `covered`, `AtCut` and
`insert_range`, and `reclaim/src/erase/disposal.rs` `intake_complete`).

`ReclamationSnapshot::certified_edges` is the history decoded at the same register revision as the
allocations, read at that snapshot's head. A range lookup walks the certified ranges in key order from the
range holding the first requested coordinate. It gathers each range's rows from the current coordinate
through the requested end, continues at the coordinate after the range, and returns unknown as soon as the
next range starts after that coordinate or the ranges run out. The model iterates every range in key order:
by `insert_range` the ranges are pairwise disjoint, so the ranges before the source's start all end before
the first requested coordinate and the model skips them exactly as the source never visits them.
Coordinates are modelled as `Nat` with successor `+ 1`.
-/

namespace RTDB.Reclaim.CertifiedRanges

variable {Edge Src : Type}

/-- `EdgeRange`: `checked` keeps every row inside `first..=last`, so rows outside it are never read. -/
structure Range (Edge : Type) where
  first : Nat
  last : Nat
  rows : Nat → List Edge

/-- The rows of `n` consecutive coordinates from `lo`. -/
def collect (rows : Nat → List Edge) (lo : Nat) : Nat → List Edge
  | 0 => []
  | n + 1 => rows lo ++ collect rows (lo + 1) n

/-- The loop of `covered`, at coordinate `through` with the edges gathered so far. -/
def walk (last : Nat) : Nat → List Edge → List (Range Edge) → Option (List Edge)
  | _, _, [] => none
  | through, gathered, range :: rest =>
    if range.last < through then walk last through gathered rest
    else if through < range.first then none
    else if last ≤ range.last then some (gathered ++ collect range.rows through (last + 1 - through))
    else walk last (range.last + 1) (gathered ++ collect range.rows through (range.last + 1 - through)) rest

/-- `covered`: `some` is `EdgeSet::Known`, `none` is `EdgeSet::Unknown(Scope::Database)`. -/
def covered (ranges : List (Range Edge)) (first last : Nat) : Option (List Edge) :=
  if last < first then some [] else walk last first [] ranges

/-- `insert_range` refuses overlapping ranges. -/
def apartRanges (a b : Range Edge) : Prop :=
  a.last < b.first ∨ b.last < a.first

theorem mem_collect {rows : Nat → List Edge} {e : Edge} (n : Nat) :
    ∀ {lo p : Nat}, lo ≤ p → p < lo + n → e ∈ rows p → e ∈ collect rows lo n := by
  induction n with
  | zero =>
    intro lo p low high _
    exfalso
    omega
  | succ n more =>
    intro lo p low high mem
    show e ∈ rows lo ++ collect rows (lo + 1) n
    by_cases same : p = lo
    · rw [same] at mem
      exact List.mem_append.mpr (Or.inl mem)
    · exact List.mem_append.mpr (Or.inr (@more (lo + 1) p (by omega) (by omega) mem))

theorem walk_known_covers {last : Nat} :
    ∀ {ranges : List (Range Edge)} {through : Nat} {gathered edges : List Edge},
      walk last through gathered ranges = some edges →
      ∀ p, through ≤ p → p ≤ last → ∃ range ∈ ranges, range.first ≤ p ∧ p ≤ range.last := by
  intro ranges
  induction ranges with
  | nil =>
    intro through gathered edges known
    simp [walk] at known
  | cons range rest more =>
    intro through gathered edges known p low high
    simp only [walk] at known
    by_cases skipped : range.last < through
    · rw [ite_eq_left skipped] at known
      obtain ⟨found, member, covers⟩ := more known p low high
      exact ⟨found, List.mem_cons.mpr (Or.inr member), covers⟩
    · rw [ite_eq_right skipped] at known
      by_cases gap : through < range.first
      · rw [ite_eq_left gap] at known
        simp at known
      · rw [ite_eq_right gap] at known
        by_cases ends : last ≤ range.last
        · exact ⟨range, List.mem_cons.mpr (Or.inl rfl), by omega, by omega⟩
        · rw [ite_eq_right ends] at known
          by_cases inside : p ≤ range.last
          · exact ⟨range, List.mem_cons.mpr (Or.inl rfl), by omega, inside⟩
          · obtain ⟨found, member, covers⟩ := more known p (by omega) high
            exact ⟨found, List.mem_cons.mpr (Or.inr member), covers⟩

theorem walk_known_keeps_edges {last : Nat} :
    ∀ {ranges : List (Range Edge)} {through : Nat} {gathered edges : List Edge},
      ranges.Pairwise apartRanges → walk last through gathered ranges = some edges →
      (∀ e ∈ gathered, e ∈ edges) ∧
        ∀ range ∈ ranges, ∀ p, through ≤ p → p ≤ last → range.first ≤ p → p ≤ range.last →
          ∀ e ∈ range.rows p, e ∈ edges := by
  intro ranges
  induction ranges with
  | nil =>
    intro through gathered edges _ known
    simp [walk] at known
  | cons range rest more =>
    intro through gathered edges apart known
    have restApart : rest.Pairwise apartRanges := (List.pairwise_cons.mp apart).2
    have fromRange : ∀ other ∈ rest, apartRanges range other := (List.pairwise_cons.mp apart).1
    simp only [walk] at known
    by_cases skipped : range.last < through
    · rw [ite_eq_left skipped] at known
      obtain ⟨kept, later⟩ := more restApart known
      refine ⟨kept, ?_⟩
      intro other member p low high first lastBound e row
      rcases List.mem_cons.mp member with same | member
      · rw [same] at lastBound
        exfalso
        omega
      · exact later other member p low high first lastBound e row
    · rw [ite_eq_right skipped] at known
      by_cases gap : through < range.first
      · rw [ite_eq_left gap] at known
        simp at known
      · rw [ite_eq_right gap] at known
        by_cases ends : last ≤ range.last
        · rw [ite_eq_left ends] at known
          simp only [Option.some.injEq] at known
          subst known
          refine ⟨fun e mem => List.mem_append.mpr (Or.inl mem), ?_⟩
          intro other member p low high first lastBound e row
          rcases List.mem_cons.mp member with same | member
          · rw [same] at row
            exact List.mem_append.mpr (Or.inr (mem_collect _ low (by omega) row))
          · rcases fromRange other member with before | after
            · exfalso
              omega
            · exfalso
              omega
        · rw [ite_eq_right ends] at known
          obtain ⟨kept, later⟩ := more restApart known
          refine ⟨fun e mem => kept e (List.mem_append.mpr (Or.inl mem)), ?_⟩
          intro other member p low high first lastBound e row
          rcases List.mem_cons.mp member with same | member
          · rw [same] at row lastBound
            exact kept e (List.mem_append.mpr (Or.inr (mem_collect _ low (by omega) row)))
          · rcases fromRange other member with before | after
            · exact later other member p (by omega) high first lastBound e row
            · exfalso
              omega

/-- Known coverage is contiguous: every requested coordinate lies in a certified range. -/
theorem known_coverage_is_contiguous {ranges : List (Range Edge)} {first last : Nat} {edges : List Edge}
    (known : covered ranges first last = some edges) :
    ∀ p, first ≤ p → p ≤ last → ∃ range ∈ ranges, range.first ≤ p ∧ p ≤ range.last := by
  intro p low high
  have ordered : ¬ last < first := by omega
  unfold covered at known
  rw [ite_eq_right ordered] at known
  exact walk_known_covers known p low high

/-- A requested coordinate outside every certified range makes the lookup unknown. -/
theorem a_gap_yields_unknown {ranges : List (Range Edge)} {first last p : Nat}
    (low : first ≤ p) (high : p ≤ last)
    (uncovered : ∀ range ∈ ranges, ¬ (range.first ≤ p ∧ p ≤ range.last)) :
    covered ranges first last = none := by
  cases known : covered ranges first last with
  | none => rfl
  | some edges =>
    obtain ⟨range, member, covers⟩ := known_coverage_is_contiguous known p low high
    exact absurd covers (uncovered range member)

/-- Known coverage preserves every certified edge recorded at a requested coordinate. -/
theorem known_coverage_keeps_every_in_range_edge {ranges : List (Range Edge)} {first last : Nat}
    {edges : List Edge} (apart : ranges.Pairwise apartRanges) (known : covered ranges first last = some edges) :
    ∀ range ∈ ranges, ∀ p, first ≤ p → p ≤ last → range.first ≤ p → p ≤ range.last →
      ∀ e ∈ range.rows p, e ∈ edges := by
  intro range member p low high
  have ordered : ¬ last < first := by omega
  unfold covered at known
  rw [ite_eq_right ordered] at known
  exact (walk_known_keeps_edges apart known).2 range member p low high

/-- Two adjacent certified ranges compose into one known lookup across both. -/
theorem adjacent_ranges_compose (left right : Range Edge) (nonempty : left.first ≤ left.last)
    (adjacent : right.first = left.last + 1) (longer : left.last < right.last) :
    covered [left, right] left.first right.last =
      some ([] ++ collect left.rows left.first (left.last + 1 - left.first)
        ++ collect right.rows (left.last + 1) (right.last + 1 - (left.last + 1))) := by
  have n1 : ¬ right.last < left.first := by omega
  have n2 : ¬ left.last < left.first := by omega
  have n3 : ¬ left.first < left.first := Nat.lt_irrefl _
  have n4 : ¬ right.last ≤ left.last := by omega
  have n5 : ¬ right.last < left.last + 1 := by omega
  have n6 : ¬ left.last + 1 < right.first := by omega
  have y7 : right.last ≤ right.last := Nat.le_refl _
  simp only [covered, walk, ite_eq_right n1, ite_eq_right n2, ite_eq_right n3, ite_eq_right n4, ite_eq_right n5, ite_eq_right n6, ite_eq_left y7]

/-- The mutant that drops the gap test: it gathers from a range that starts after the current coordinate. -/
def walkWithoutGapTest (last : Nat) : Nat → List Edge → List (Range Edge) → Option (List Edge)
  | _, _, [] => none
  | through, gathered, range :: rest =>
    if range.last < through then walkWithoutGapTest last through gathered rest
    else if last ≤ range.last then some (gathered ++ collect range.rows through (last + 1 - through))
    else walkWithoutGapTest last (range.last + 1)
      (gathered ++ collect range.rows through (range.last + 1 - through)) rest

/-- Under the mutant, a single range certified only from coordinate 1 reports a lookup from 0 as known,
although coordinate 0 is certified by no range. -/
theorem the_gap_mutant_reports_an_uncertified_coordinate_as_known (rows : Nat → List Edge) :
    (walkWithoutGapTest 1 0 [] [{ first := 1, last := 1, rows := rows }]).isSome = true ∧
      covered [{ first := 1, last := 1, rows := rows }] 0 1 = none := by
  constructor
  · simp [walkWithoutGapTest]
  · exact a_gap_yields_unknown (p := 0) (Nat.le_refl 0) (Nat.zero_le 1) (by simp)

/-- The intake evidence `AtCut` reads: watermarks keyed by exact cut and source, and the source inventory. -/
structure Certified (Src : Type) where
  intake : Nat → Src → Option Nat
  inventory : Option (Nat × List (Src × Nat))

/-- `source_heads`: only an inventory certified at the snapshot head. -/
def sourceHeads (certified : Certified Src) (head : Nat) : Option (List (Src × Nat)) :=
  match certified.inventory with
  | some (cut, heads) => if cut = head then some heads else none
  | none => none

/-- `intake_complete(edges, head)` with `intake_at` read at exactly `head`. -/
def intakeComplete (certified : Certified Src) (head : Nat) : Prop :=
  ∃ heads, sourceHeads certified head = some heads ∧
    ∀ source position, (source, position) ∈ heads →
      ∃ resolved, certified.intake head source = some resolved ∧ position ≤ resolved

theorem complete_intake_is_certified_at_the_exact_cut {certified : Certified Src} {head : Nat}
    (complete : intakeComplete certified head) :
    ∃ heads, certified.inventory = some (head, heads) ∧
      ∀ source position, (source, position) ∈ heads →
        ∃ resolved, certified.intake head source = some resolved ∧ position ≤ resolved := by
  obtain ⟨heads, inventory, resolved⟩ := complete
  refine ⟨heads, ?_, resolved⟩
  unfold sourceHeads at inventory
  cases stored : certified.inventory with
  | none =>
    simp [stored] at inventory
  | some pair =>
    obtain ⟨cut, listed⟩ := pair
    simp only [stored] at inventory
    by_cases same : cut = head
    · rw [ite_eq_left same] at inventory
      simp only [Option.some.injEq] at inventory
      rw [same, inventory]
    · rw [ite_eq_right same] at inventory
      simp at inventory

/-- An intake certificate at a different cut cannot authorize disposal at the head. -/
theorem intake_at_a_different_cut_cannot_authorize {certified : Certified Src} {head : Nat}
    {heads : List (Src × Nat)} {source : Src} {position : Nat}
    (inventory : sourceHeads certified head = some heads) (listed : (source, position) ∈ heads)
    (absent : certified.intake head source = none) :
    ¬ intakeComplete certified head := by
  rintro ⟨others, same, complete⟩
  rw [inventory] at same
  simp only [Option.some.injEq] at same
  subst same
  obtain ⟨resolved, recorded, _⟩ := complete source position listed
  rw [absent] at recorded
  simp at recorded

/-- The mutant that reads the nearest earlier watermark. -/
def earlierIntakeComplete (certified : Certified Src) (head : Nat) : Prop :=
  ∃ heads, sourceHeads certified head = some heads ∧
    ∀ source position, (source, position) ∈ heads →
      ∃ cut resolved, cut ≤ head ∧ certified.intake cut source = some resolved ∧ position ≤ resolved

/-- One source inventoried at head 1, with intake certified only at the earlier cut 0. -/
def staleIntake : Certified Unit where
  intake := fun cut _ => if cut = 0 then some 5 else none
  inventory := some (1, [((), 5)])

theorem the_nearest_earlier_watermark_mutant_authorizes_a_stale_intake :
    earlierIntakeComplete staleIntake 1 ∧ ¬ intakeComplete staleIntake 1 := by
  constructor
  · unfold earlierIntakeComplete
    refine ⟨[((), 5)], rfl, ?_⟩
    intro source position listed
    have five : position = 5 := by
      simp at listed
      omega
    exact ⟨0, 5, Nat.zero_le 1, rfl, by omega⟩
  · exact intake_at_a_different_cut_cannot_authorize (heads := [((), 5)]) (source := ()) (position := 5)
      rfl (List.mem_singleton.mpr rfl) rfl

end RTDB.Reclaim.CertifiedRanges
