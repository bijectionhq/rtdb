import RTDB.Reclaim.CatalogAllocation

set_option autoImplicit false

/-!
Cost of locating the first unused ordinal after all reservations in a
stable catalog inventory. A cell can be a row or the maximum in one
partition of a directory. Zero means no contribution, including names
outside the child language. A child at ordinal i contributes i + 1.

The worst case below allows each unseen cell to vary independently
between zero and its certified upper bound. A tighter bound or a
different access primitive changes this problem.
-/

namespace RTDB.Reclaim.CatalogInventory

open RTDB.Core.Encoding

variable {α : Type} {rows seen : List α} {floor k : Nat} {cap x y : α → Nat}

/-- The source cursor is a floor even for an empty inventory. -/
def least (rows : List α) (floor : Nat) (x : α → Nat) : Nat :=
  rows.foldl (fun c i => max c (x i)) floor

theorem least_le : least rows floor x ≤ k ↔ floor ≤ k ∧ ∀ i ∈ rows, x i ≤ k := by
  induction rows generalizing floor with
  | nil => simp [least]
  | cons i rows ih =>
    change least rows (max floor (x i)) x ≤ k ↔ _
    rw [ih, Nat.max_le]
    simp only [List.forall_mem_cons, and_assoc]

theorem covers : floor ≤ least rows floor x ∧ ∀ i ∈ rows, x i ≤ least rows floor x :=
  least_le.mp (Nat.le_refl _)

def Valid (cap x : α → Nat) := ∀ i, x i ≤ cap i

def Agrees (seen : List α) (x y : α → Nat) := ∀ i ∈ seen, x i = y i

def Possible (cap : α → Nat) (seen : List α) (x y : α → Nat) : Prop :=
  Valid cap y ∧ Agrees seen x y

section

variable [DecidableEq α]

def fill (seen : List α) (x rest : α → Nat) (i : α) : Nat :=
  if i ∈ seen then x i else rest i

def low (rows : List α) (floor : Nat) (seen : List α) (x : α → Nat) :=
  least rows floor (fill seen x (fun _ => 0))

def high (rows : List α) (floor : Nat) (cap : α → Nat) (seen : List α) (x : α → Nat) :=
  least rows floor (fill seen x cap)

theorem bounds (ok : Possible cap seen x y) :
    low rows floor seen x ≤ least rows floor y ∧
    least rows floor y ≤ high rows floor cap seen x := by
  constructor
  · apply least_le.mpr
    refine ⟨covers.1, fun i mem => ?_⟩
    by_cases read : i ∈ seen
    · simpa only [fill, read, ite_true, ok.2 i read] using
        (covers (floor := floor) (x := y)).2 i mem
    · simp [fill, read]
  · apply least_le.mpr
    refine ⟨covers.1, fun i mem => ?_⟩
    apply Nat.le_trans _ ((covers (floor := floor) (x := fill seen x cap)).2 i mem)
    by_cases read : i ∈ seen
    · simp [fill, read, ok.2 i read]
    · simpa only [fill, read, ite_false] using ok.1 i

/-- All intermediate cursors can occur. Clipping every unobserved
cell at k realizes the requested value without selecting a witness. -/
theorem possible (valid : Valid cap x) :
    (∃ y, Possible cap seen x y ∧ least rows floor y = k) ↔
      low rows floor seen x ≤ k ∧ k ≤ high rows floor cap seen x := by
  constructor
  · rintro ⟨y, ok, rfl⟩
    exact bounds ok
  rintro ⟨lo, hi⟩
  let y := fill seen x (fun i => min k (cap i))
  refine ⟨y, ⟨?_, ?_⟩, Nat.le_antisymm ?_ ?_⟩
  · intro i
    unfold y fill
    split
    · exact valid i
    · exact Nat.min_le_right _ _
  · intro i read
    simp [y, fill, read]
  · obtain ⟨base, cells⟩ := least_le.mp lo
    refine least_le.mpr ⟨base, fun i mem => ?_⟩
    by_cases read : i ∈ seen
    · simpa [y, fill, read] using cells i mem
    · simpa only [y, fill, read, ite_false] using Nat.min_le_left k (cap i)
  · apply Nat.le_of_not_gt
    intro gap
    apply Nat.not_le_of_lt gap
    apply Nat.le_trans hi
    refine least_le.mpr ⟨covers.1, fun i mem => ?_⟩
    have le := (covers (floor := floor) (x := y)).2 i mem
    by_cases read : i ∈ seen
    · simpa only [y, fill, read, ite_true] using le
    · simp only [y, fill, read, ite_false] at le ⊢
      rcases Nat.le_total k (cap i) with ge | le'
      · rw [Nat.min_eq_left ge] at le
        exact False.elim (Nat.not_le_of_lt gap le)
      · rwa [Nat.min_eq_right le'] at le

/-- No unseen cell can raise the running maximum exactly when all
completions give the same answer. This includes a prior issuer bound. -/
theorem stop (valid : Valid cap x) :
    (∀ y, Possible cap seen x y → least rows floor y = least rows floor x) ↔
      ∀ i ∈ rows, i ∉ seen → cap i ≤ low rows floor seen x := by
  have limits := bounds (rows := rows) (floor := floor) (seen := seen)
    (x := x) (y := x) (cap := cap) ⟨valid, fun _ _ => rfl⟩
  constructor
  · intro unique i mem absent
    have all := Nat.le_trans limits.1 limits.2
    have fixed : low rows floor seen x = high rows floor cap seen x := by
      obtain ⟨a, ok, left⟩ := (possible valid).mpr ⟨Nat.le_refl _, all⟩
      obtain ⟨b, ok', right⟩ := (possible valid).mpr ⟨all, Nat.le_refl _⟩
      exact left.symm.trans ((unique a ok).trans ((unique b ok').symm.trans right))
    rw [fixed]
    have h := (covers (floor := floor) (x := fill seen x cap)).2 i mem
    simpa only [high, fill, absent, ite_false] using h
  · intro covered y ok
    have fixed : high rows floor cap seen x ≤ low rows floor seen x := by
      refine least_le.mpr ⟨covers.1, fun i mem => ?_⟩
      by_cases read : i ∈ seen
      · simpa only [low, fill, read, ite_true] using
          (covers (floor := floor) (x := fill seen x (fun _ => 0))).2 i mem
      · simpa only [fill, read, ite_false] using covered i mem read
    have range := bounds (rows := rows) (floor := floor) ok
    exact Nat.le_antisymm (Nat.le_trans range.2 (Nat.le_trans fixed limits.1))
      (Nat.le_trans limits.2 (Nat.le_trans fixed range.1))

open CatalogAllocation

/-- Count distinct answers still possible after a partial listing,
without giving the decoder the unseen cells. -/
theorem exact_codes (valid : Valid cap x) {limit : Nat} (base : floor ≤ limit)
    (limits : ∀ i ∈ rows, cap i ≤ limit) (horizon width : Nat) :
    Fits (Possible cap seen x) (fun y => observe limit horizon (least rows floor y)) width ↔
      remaining limit horizon (low rows floor seen x) -
        remaining limit horizon (high rows floor cap seen x) + 1 ≤ width := by
  have prior := bounds (rows := rows) (floor := floor) (seen := seen)
    (x := x) (y := x) (cap := cap) ⟨valid, fun _ _ => rfl⟩
  refine interval_codes (least rows floor) (Nat.le_trans prior.1 prior.2)
    ?_ (fun _ => possible valid) horizon width
  refine least_le.mpr ⟨base, fun i mem => ?_⟩
  apply Nat.le_trans _ (limits i mem)
  unfold fill
  split
  · exact valid i
  · exact Nat.le_refl _

end

/-- A deterministic adaptive reader. Its next address may depend on
every previous answer. The trace counts repeated reads individually. -/
inductive Plan (α : Type) where
  | done (cursor : Nat)
  | read (cell : α) (next : Nat → Plan α)

def Plan.run (x : α → Nat) : Plan α → List α × Nat
  | .done cursor => ([], cursor)
  | .read i next =>
    let result := (next (x i)).run x
    (i :: result.1, result.2)

def Correct (cap : α → Nat) (rows : List α) (floor : Nat) (p : Plan α) :=
  ∀ x, Valid cap x → (p.run x).2 = least rows floor x

variable {p : Plan α}

theorem Plan.stable (p : Plan α) (same : Agrees (p.run x).1 x y) :
    p.run x = p.run y := by
  induction p with
  | done => rfl
  | read i next ih =>
    change Agrees (i :: ((next (x i)).run x).1) x y at same
    have read := same i (.head _)
    have rest := ih (x i) (fun j mem => same j (List.mem_cons_of_mem _ mem))
    simp only [Plan.run]
    rw [← read, rest]

def eligible (cap : α → Nat) (rows : List α) (base : Nat) : List α :=
  rows.filter (fun i => decide (base < cap i))

/-- The scan uses each rising cursor as a new threshold for which
addresses could still matter. -/
def scan (cap : α → Nat) : List α → Nat → Plan α
  | [], base => .done base
  | i :: rest, base =>
    if base < cap i then .read i fun n => scan cap rest (max base n)
    else scan cap rest base

theorem correct (cap : α → Nat) (rows : List α) (floor : Nat) :
    Correct cap rows floor (scan cap rows floor) := by
  intro x valid
  induction rows generalizing floor with
  | nil => rfl
  | cons i rest ih =>
    change _ = least rest (max floor (x i)) x
    rw [scan]
    split
    · exact ih _
    · rename_i skip
      rw [Nat.max_eq_left (Nat.le_trans (valid i) (Nat.le_of_not_gt skip))]
      exact ih _

theorem cost (cap : α → Nat) (rows : List α) (x : α → Nat) (floor : Nat) :
    ((scan cap rows floor).run x).1.length ≤ (eligible cap rows floor).length := by
  suffices ∀ base, floor ≤ base →
      ((scan cap rows base).run x).1.length ≤ (eligible cap rows floor).length from
    this floor (Nat.le_refl _)
  induction rows with
  | nil => exact fun _ _ => Nat.le_refl _
  | cons i rest ih =>
    intro base grows
    rw [scan]
    split
    · rename_i read
      have wanted := Nat.lt_of_le_of_lt grows read
      simp only [eligible, List.filter_cons, wanted, decide_true, ite_true, List.length_cons,
        Plan.run]
      exact Nat.succ_le_succ (ih _ (Nat.le_trans grows (Nat.le_max_left _ _)))
    · have kept : (eligible cap rest floor).length ≤ (eligible cap (i :: rest) floor).length := by
        simp only [eligible, List.filter_cons]
        split <;> simp
      exact Nat.le_trans (ih _ grows) kept

section

variable [DecidableEq α]

/-- Every correct adaptive plan must inspect any cell with a ceiling
above its final answer, even on runs where the cell is empty. -/
theorem required (ok : Correct cap rows floor p) (valid : Valid cap x) :
    eligible cap rows (least rows floor x) ⊆ (p.run x).1 := by
  have fixed (y : α → Nat) (possible' : Possible cap (p.run x).1 x y) :
      least rows floor y = least rows floor x := by
    rw [← ok _ valid, ← ok _ possible'.1, p.stable possible'.2]
  have low_le := (bounds (rows := rows) (floor := floor) (seen := (p.run x).1)
    (x := x) (y := x) (cap := cap) ⟨valid, fun _ _ => rfl⟩).1
  intro i mem
  obtain ⟨cell, larger⟩ := List.mem_filter.mp mem
  by_cases read : i ∈ (p.run x).1
  · exact read
  · have le := (stop valid).mp fixed i cell read
    exact False.elim (Nat.not_lt_of_le (Nat.le_trans le low_le) (of_decide_eq_true larger))

/-- Map a required address to its first occurrence in the trace.
The proof constructs the injection with decidable equality. -/
private theorem length_le {a b : List α} (distinct : a.Nodup) (subset : a ⊆ b) :
    a.length ≤ b.length := by
  let address (i : Fin a.length) := a.get i
  have present (i : Fin a.length) := List.idxOf_lt_length_of_mem (subset (a.get_mem i))
  let first (i : Fin a.length) : Fin b.length := ⟨b.idxOf (address i), present i⟩
  have back (i : Fin a.length) : b.get (first i) = a.get i :=
    List.getElem_idxOf (present i)
  apply fit_codes first
  intro i j same
  apply Fin.ext
  exact distinct.eq_of_getElem_eq i.isLt j.isLt
    ((back i).symm.trans ((congrArg b.get same).trans (back j)))

theorem lower (distinct : rows.Nodup) (ok : Correct cap rows floor p) (valid : Valid cap x) :
    (eligible cap rows (least rows floor x)).length ≤ (p.run x).1.length :=
  length_le (List.filter_sublist.nodup distinct) (required ok valid)

/-- Worst-case probe complexity is exactly the number of cells whose
certified maximum exceeds the source cursor. An empty inventory is
already a worst-case input for every correct deterministic plan. -/
theorem optimal (cap : α → Nat) (distinct : rows.Nodup) (floor budget : Nat) :
    (∃ p, Correct cap rows floor p ∧ ∀ x, Valid cap x → (p.run x).1.length ≤ budget) ↔
      (eligible cap rows floor).length ≤ budget := by
  constructor
  · rintro ⟨plan, ok, bounded⟩
    let empty := fun _ : α => 0
    have valid : Valid cap empty := fun _ => Nat.zero_le _
    have fixed : least rows floor empty = floor :=
      Nat.le_antisymm (least_le.mpr ⟨Nat.le_refl _, fun _ _ => Nat.zero_le _⟩) covers.1
    have needed := Nat.le_trans (lower distinct ok valid) (bounded _ valid)
    rwa [fixed] at needed
  · intro enough
    exact ⟨_, correct cap rows floor, fun x _ => Nat.le_trans (cost cap rows x floor) enough⟩

/-- Without side information every cell must be read on every run
that leaves any space for a future child. -/
theorem full_scan {limit : Nat} (distinct : rows.Nodup)
    (ok : Correct (fun _ => limit) rows floor p) (valid : Valid (fun _ => limit) x)
    (space : least rows floor x < limit) : rows.length ≤ (p.run x).1.length := by
  have need := lower distinct ok valid
  unfold eligible at need
  rwa [List.length_filter_eq_length_iff.mpr (fun _ _ => decide_eq_true space)] at need

end

end RTDB.Reclaim.CatalogInventory
