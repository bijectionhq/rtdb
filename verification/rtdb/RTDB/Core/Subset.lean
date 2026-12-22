import RTDB.Core.Encoding

set_option autoImplicit false

/-!
For a fixed list of distinct names, the stable subsets form an exact
binary code. Neither the carrier nor the names themselves need to be
encoded a second time. No ordering or finite enumeration of the
ambient name type is required.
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

def pack : List α → List α → Nat
  | [], _ => 0
  | x :: names, chosen => 2 * pack names chosen + if x ∈ chosen then 1 else 0

def unpack : List α → Nat → List α
  | [], _ => []
  | x :: names, i =>
    if i % 2 = 1 then x :: unpack names (i / 2) else unpack names (i / 2)

theorem packed (names chosen : List α) :
    pack names chosen < 2 ^ names.length ∧
    unpack names (pack names chosen) = names.filter (fun x => decide (x ∈ chosen)) := by
  induction names with
  | nil => simp [pack, unpack]
  | cons x names ih =>
    obtain ⟨bound, back⟩ := ih
    rw [List.length_cons, Nat.pow_succ, pack, unpack, List.filter_cons]
    by_cases h : x ∈ chosen
    · simp only [h, ite_true, decide_true]
      have rem : (2 * pack names chosen + 1) % 2 = 1 := by omega
      have div : (2 * pack names chosen + 1) / 2 = pack names chosen := by omega
      simp only [rem, div, ite_true, back, and_true]
      omega
    · simp only [h, ite_false, decide_false, Nat.add_zero]
      have div : 2 * pack names chosen / 2 = pack names chosen := by omega
      simp [div, back]
      omega

omit [DecidableEq α] in
theorem sources (names : List α) (i : Nat) :
    ∀ x ∈ unpack names i, x ∈ names := by
  induction names generalizing i with
  | nil => simp [unpack]
  | cons y names ih =>
    intro x h
    rw [unpack] at h
    split at h
    · rcases List.mem_cons.mp h with rfl | m
      · exact .head _
      · exact .tail _ (ih _ _ m)
    · exact .tail _ (ih _ _ h)

theorem outside {x : α} {names : List α} (absent : x ∉ names) (chosen : List α) :
    pack names (x :: chosen) = pack names chosen := by
  induction names with
  | nil => rfl
  | cons y names ih =>
    simp only [List.mem_cons, not_or] at absent
    simp [pack, Ne.symm absent.1, ih absent.2]

theorem unpacked {names : List α} (unique : names.Nodup) {i : Nat} (bound : i < 2 ^ names.length) :
    pack names (unpack names i) = i := by
  induction names generalizing i with
  | nil =>
    simp [pack] at bound ⊢
    omega
  | cons x names ih =>
    rw [List.length_cons, Nat.pow_succ] at bound
    obtain ⟨fresh, tail⟩ := List.nodup_cons.mp unique
    have old := ih tail (i := i / 2) (by omega)
    rw [unpack]
    split
    · rw [pack, outside fresh, old, ite_eq_left (List.mem_cons_self ..)]
      omega
    · have h : x ∉ unpack names (i / 2) := fun m => fresh (sources _ _ _ m)
      rw [pack, old, ite_eq_right h]
      omega

def subsets {names : List α} (unique : names.Nodup) :
    Ranking (stable names) (2 ^ names.length) where
  rank := pack names
  decode := unpack names
  positive := Nat.pow_pos (by decide)
  packed xs legal := ⟨(packed names xs).1, (packed names xs).2.trans legal⟩
  unpacked i bound := by
    have back := unpacked unique bound
    refine ⟨?_, back⟩
    exact (packed names (unpack names i)).2.symm.trans (congrArg (unpack names) back)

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
