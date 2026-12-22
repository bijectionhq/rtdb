import RTDB.Core.Encoding

set_option autoImplicit false

/-!
For a fixed list of distinct names, the stable subsets form an exact
binary code. Neither the carrier nor the names themselves need to be
encoded a second time. No ordering or finite enumeration of the
ambient name type is required.

A public cardinality predicate can restrict the admissible subsets.
The next bit leaves the predicate unchanged or consumes one selected
item. The two branches occupy consecutive intervals, even when some
sizes are forbidden or one of the branches is empty.
-/

namespace RTDB.Core.Encoding.Subset

variable {α : Type} [DecidableEq α]

def stable (names chosen : List α) : Prop :=
  names.filter (fun x => decide (x ∈ chosen)) = chosen

theorem filtered (names : List α) (p : α → Bool) : stable names (names.filter p) := by
  unfold stable
  apply List.filter_congr
  intro x mem
  simp [mem]

theorem ext {names xs ys : List α} (left : stable names xs) (right : stable names ys)
    (same : ∀ x ∈ names, x ∈ xs ↔ x ∈ ys) : xs = ys := by
  apply left.symm.trans
  apply Eq.trans _ right
  apply List.filter_congr
  intro x mem
  simp [same x mem]

/-- Map distinct required elements to their first occurrences in a list.
The injection uses the supplied equality decision. -/
theorem length_le {a b : List α} (distinct : a.Nodup) (subset : a ⊆ b) :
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

def more (p : Nat → Bool) (n : Nat) := p (n + 1)

def count : Nat → (Nat → Bool) → Nat
  | 0, p => if p 0 then 1 else 0
  | n + 1, p => count n p + count n (more p)

def chosen (names xs : List α) := names.filter (fun x => decide (x ∈ xs))

def rank : List α → (Nat → Bool) → List α → Nat
  | [], _, _ => 0
  | a :: tail, p, xs =>
    if a ∈ xs then count tail.length p + rank tail (more p) xs else rank tail p xs

def decode : List α → (Nat → Bool) → Nat → List α
  | [], _, _ => []
  | a :: tail, p, i =>
    if i < count tail.length p then decode tail p i
    else a :: decode tail (more p) (i - count tail.length p)

theorem ranked (names xs : List α) (p : Nat → Bool)
    (ok : p (chosen names xs).length) :
    rank names p xs < count names.length p ∧
    decode names p (rank names p xs) = chosen names xs := by
  induction names generalizing p with
  | nil => simp only [chosen, List.filter_nil, List.length_nil] at ok; simp [rank, decode, count, chosen, ok]
  | cons a tail ih =>
    rw [rank, decode, List.length_cons, count]
    by_cases h : a ∈ xs
    · have eq : chosen (a :: tail) xs = a :: chosen tail xs := by simp [chosen, h]
      rw [eq, List.length_cons] at ok
      obtain ⟨bound, back⟩ := ih (more p) ok
      simp only [ite_eq_left h, eq, Nat.add_lt_add_iff_left]
      rw [ite_eq_right (by omega), Nat.add_sub_cancel_left, back]
      exact ⟨bound, rfl⟩
    · have eq : chosen (a :: tail) xs = chosen tail xs := by simp [chosen, h]
      rw [eq] at ok
      obtain ⟨bound, back⟩ := ih p ok
      rw [ite_eq_right h, ite_eq_left bound, back, eq]
      exact ⟨by omega, rfl⟩

omit [DecidableEq α] in
private theorem contained (names : List α) (p : Nat → Bool) (i : Nat) :
    decode names p i ⊆ names := by
  induction names generalizing p i with
  | nil => exact List.Subset.refl []
  | cons a tail ih =>
    rw [decode]
    split
    · exact fun _ h => .tail _ (ih _ _ h)
    · exact List.cons_subset_cons _ (ih _ _)

private theorem fresh {a : α} {names : List α} (absent : a ∉ names)
    (xs : List α) (p : Nat → Bool) :
    rank names p (a :: xs) = rank names p xs := by
  induction names generalizing p with
  | nil => rfl
  | cons b names ih =>
    simp only [List.mem_cons, not_or] at absent
    simp [rank, Ne.symm absent.1, ih absent.2]

theorem decoded {names : List α} (distinct : names.Nodup)
    (p : Nat → Bool) (i : Nat) (ok : i < count names.length p) :
    p (decode names p i).length ∧ rank names p (decode names p i) = i ∧
    chosen names (decode names p i) = decode names p i := by
  induction names generalizing i p with
  | nil =>
    simp [count] at ok
    simp [decode, rank, chosen]
    split at ok <;> simp_all
  | cons a tail ih =>
    obtain ⟨absent, unique⟩ := List.nodup_cons.mp distinct
    rw [List.length_cons, count] at ok
    rw [decode, rank]
    split
    · next bound =>
        have missing : a ∉ decode tail p i := fun mem => absent (contained tail p i mem)
        rw [ite_eq_right missing]
        obtain ⟨valid, back, same⟩ := ih unique _ _ bound
        refine ⟨valid, back, ?_⟩
        simp [chosen, missing] at same ⊢
        exact same
    · next high =>
        obtain ⟨valid, back, same⟩ := ih unique (more p) (i - count tail.length p) (by omega)
        rw [ite_eq_left List.mem_cons_self, fresh absent, back]
        refine ⟨valid, by omega, ?_⟩
        have h (xs : List α) : chosen (a :: tail) (a :: xs) = a :: chosen tail xs := by
          unfold chosen
          rw [List.filter_cons, ite_eq_left (by simp)]
          exact congrArg (List.cons a) (List.filter_congr (fun b mem => by
            have ne : b ≠ a := fun eq => absent (eq ▸ mem)
            simp [ne]))
        rw [h, same]

def allowed (names : List α) (p : Nat → Bool) (xs : List α) : Prop :=
  stable names xs ∧ p xs.length

def ranking {names : List α} (distinct : names.Nodup) (p : Nat → Bool)
    (inhabited : 0 < count names.length p) :
    Ranking (allowed names p) (count names.length p) where
  rank := rank names p
  decode := decode names p
  positive := inhabited
  packed xs ok := by
    have same : chosen names xs = xs := ok.1
    obtain ⟨bound, back⟩ := ranked names xs p (same.symm ▸ ok.2)
    exact ⟨bound, back.trans same⟩
  unpacked i ok := by
    obtain ⟨valid, back, same⟩ := decoded distinct p i ok
    exact ⟨⟨same, valid⟩, back⟩

/-- Split the admitted sizes into two disjoint families. -/
theorem split (n : Nat) (p l r : Nat → Bool)
    (select : ∀ i, i ≤ n → p i = (l i || r i))
    (disjoint : ∀ i, i ≤ n → l i → r i = false) :
    count n p = count n l + count n r := by
  induction n generalizing p l r with
  | zero =>
    specialize select 0 (Nat.le_refl _)
    specialize disjoint 0 (Nat.le_refl _)
    cases h : l 0 <;> simp [count, select, h, show l 0 = true → r 0 = false from disjoint] at *
  | succ n ih =>
    rw [count, count, count]
    rw [ih p l r (fun i h => select _ (by omega)) (fun i h => disjoint _ (by omega))]
    rw [ih (more p) (more l) (more r) (fun i h => select (i + 1) (by omega))
      (fun i h => disjoint (i + 1) (by omega))]
    omega

theorem all (n : Nat) (p : Nat → Bool) (accept : ∀ i, i ≤ n → p i) :
    count n p = 2 ^ n := by
  induction n generalizing p with
  | zero => simp [count, accept]
  | succ n ih =>
    rw [count, ih p (fun i h => accept i (by omega)),
        ih (more p) (fun i h => accept (i + 1) (by omega)), Nat.pow_succ]
    omega

theorem empty (n : Nat) : count n (fun _ => false) = 0 := by
  induction n with
  | zero => rfl
  | succ n ih =>
    rw [count, show more (fun _ => false) = fun _ => false from rfl, ih]

def hasSize (k : Nat) (i : Nat) := decide (i = k)

def below (k : Nat) (i : Nat) := decide (i < k)

theorem below_succ (n k : Nat) :
    count n (below (k + 1)) = count n (below k) + count n (hasSize k) := by
  apply split
  · intro i _
    apply Bool.eq_iff_iff.mpr
    simp only [below, hasSize, Bool.or_eq_true, decide_eq_true_eq]
    constructor
    · exact fun h => Nat.lt_or_eq_of_le (Nat.le_of_lt_succ h)
    · rintro (h | rfl)
      · exact Nat.lt_succ_of_lt h
      · exact Nat.le_refl _
  · intro i _
    simp only [below, hasSize, decide_eq_true_eq, decide_eq_false_iff_not]
    exact Nat.ne_of_lt

def subsets {names : List α} (unique : names.Nodup) :
    Ranking (stable names) (2 ^ names.length) := by
  have n := all names.length (fun _ => true) (fun _ _ => rfl)
  have both : allowed names (fun _ => true) = stable names := by
    funext xs
    simp [allowed]
  exact (both ▸ n ▸ ranking unique (fun _ => true) (by rw [n]; exact Nat.pow_pos (by decide)))

/-- Each named yes/no question costs one bit if every joint pattern
    occurs. The code recovers the complete subset on these fixed names. -/
theorem capacity_iff {X : Type} {allowed : X → Prop} {names : List α} {query : X → α → Bool}
    (unique : names.Nodup)
    (realise : ∀ p : α → Bool, ∃ x, allowed x ∧ ∀ a ∈ names, query x a = p a)
    (width : Nat) :
    Fits allowed (fun x => names.filter (query x)) width ↔ 2 ^ names.length ≤ width := by
  refine (subsets unique).image_iff (fun x => names.filter (query x)) id
    (fun _ _ => filtered ..) ?_ (fun _ _ _ _ eq => eq)
  intro chosen stable
  obtain ⟨x, ok, answer⟩ := realise (fun a => decide (a ∈ chosen))
  exact ⟨x, ok, (List.filter_congr answer).trans stable⟩

end RTDB.Core.Encoding.Subset
