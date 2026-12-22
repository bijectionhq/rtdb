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

end RTDB.Reclaim.CatalogInventory
