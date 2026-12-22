import RTDB.Repr.CowSplit

set_option autoImplicit false

/-!
# RTDB.Repr.CowBalanced

Where `split_step.rs` `cut_balanced` puts each item. `CowSplit.balancedSize` gives the page sizes; this file gives
the pages themselves and the place of every item, as `CowSplit.cut_places` did for the cut at `k / w`.

* `cutN_length`, `cut_length`: `cut w` makes `⌈n / w⌉` pages.
* `base`, `extra`, `cutBalanced`: the balanced cut of `n` items over `pageTotal n M` pages, written as the cut at
  width `base + 1` of the first `extra * (base + 1)` items followed by the cut at width `base` of the rest. Page `p`
  takes `balancedSize n M p` items: the first `extra` pages one more than `base`.
* `balancedPage`, `balancedPlace`, `balanced_places`: item `k` lands on page `k / (base + 1)` at place
  `k % (base + 1)` when `k < extra * (base + 1)`, and on page `extra + (k - extra * (base + 1)) / base` at place
  `(k - extra * (base + 1)) % base` after. Bijection's `Theory.CowLayout.rtdb_page` is restated on these.
* `balanced_extra_le`: the first part never runs past the run, `extra * (base + 1) ≤ n`.
* Fault control `uniform_misplaces`: at `4033` edges and fanout `64` the cut at `k / splitWidth` (the pre-22-Dec
  cut) puts the last edge on page `63`, the balanced cut on page `63` too but at place `62`, not `0`: the old
  `cowPage` is not where `cut_balanced` puts item `4032`.

What it does not prove. That `cutBalanced` is the list `cut_balanced` returns is read from `split_step.rs` (its
Verus contract states the sizes, `balanced_size`, and that the pages flatten to the run); the link equates
`balanced_size` only.
-/

namespace RTDB.Repr.CowSplit

theorem cutN_nil {α : Type} (w : Nat) : ∀ fuel, cutN w fuel ([] : List α) = []
  | 0 => rfl
  | _ + 1 => rfl

/-- `cut_pages` with enough room makes `⌈n / w⌉` pages. -/
theorem cutN_length {α : Type} (w : Nat) (pos : 0 < w) : ∀ (fuel : Nat) (xs : List α),
    (xs.length + w - 1) / w ≤ fuel → (cutN w fuel xs).length = (xs.length + w - 1) / w
  | 0, xs, room => by
    simp only [cutN, List.length_nil]
    have h0 : (xs.length + w - 1) / w = 0 := Nat.eq_zero_of_le_zero room
    omega
  | fuel + 1, [], _ => by
    simp only [cutN, List.length_nil]
    exact (Nat.div_eq_of_lt (by omega)).symm
  | fuel + 1, x :: rest, room => by
    have step : (cutN w (fuel + 1) (x :: rest)).length =
        (cutN w fuel ((x :: rest).drop w)).length + 1 := by
      simp only [cutN, List.length_cons]
    have one : 0 < (x :: rest).length := Nat.succ_pos _
    rw [step]
    by_cases fits : (x :: rest).length ≤ w
    · rw [List.drop_eq_nil_of_le fits, cutN_nil, List.length_nil, Nat.zero_add]
      symm
      apply Nat.div_eq_of_lt_le
      · simp only [Nat.one_mul]
        omega
      · simp only [Nat.add_mul, Nat.one_mul]
        omega
    · have le : w ≤ (x :: rest).length := by omega
      have key : ((x :: rest).length + w - 1) / w = ((x :: rest).length - w + w - 1) / w + 1 := by
        rw [show (x :: rest).length + w - 1 = ((x :: rest).length - w + w - 1) + w by omega,
          Nat.add_div_right _ pos]
      have ih := cutN_length w pos fuel ((x :: rest).drop w)
        (by rw [List.length_drop]; omega)
      rw [ih, List.length_drop]
      omega

/-- `cut w` makes `⌈n / w⌉` pages. -/
theorem cut_length {α : Type} (w : Nat) (pos : 0 < w) (xs : List α) :
    (cut w xs).length = (xs.length + w - 1) / w := by
  apply cutN_length w pos
  rcases Nat.eq_zero_or_pos xs.length with zero | some
  · rw [zero]
    exact Nat.le_of_eq (Nat.div_eq_of_lt (by omega))
  · have h := Nat.le_mul_of_pos_right xs.length pos
    have lt : (xs.length + w - 1) / w < xs.length + 1 := by
      rw [Nat.div_lt_iff_lt_mul pos, Nat.add_mul, Nat.one_mul]
      omega
    omega

/-- Every page takes `n / pages` items, or one more. -/
def base (n M : Nat) : Nat := n / pageTotal n M

/-- The pages that take one more. -/
def extra (n M : Nat) : Nat := n % pageTotal n M

theorem pageTotal_pos (n M : Nat) : 0 < pageTotal n M := by
  unfold pageTotal
  split <;> omega

/-- **The first part never runs past the run.** -/
theorem balanced_extra_le (n M : Nat) : extra n M * (base n M + 1) ≤ n := by
  have split := Nat.div_add_mod n (pageTotal n M)
  have lt := Nat.mod_lt n (pageTotal_pos n M)
  have le : extra n M * base n M ≤ pageTotal n M * base n M :=
    Nat.mul_le_mul_right _ (Nat.le_of_lt lt)
  unfold base extra at le ⊢
  rw [Nat.mul_add, Nat.mul_one]
  omega

/-- `cut_balanced`: the first `extra` pages of `base + 1` items, then pages of `base` items. -/
def cutBalanced {α : Type} (M : Nat) (xs : List α) : List (List α) :=
  cut (base xs.length M + 1) (xs.take (extra xs.length M * (base xs.length M + 1))) ++
    cut (base xs.length M) (xs.drop (extra xs.length M * (base xs.length M + 1)))

/-- The page `cut_balanced` puts item `k` of `n` on. -/
def balancedPage (n M k : Nat) : Nat :=
  if k < extra n M * (base n M + 1) then k / (base n M + 1)
  else extra n M + (k - extra n M * (base n M + 1)) / base n M

/-- The place of item `k` on its page. -/
def balancedPlace (n M k : Nat) : Nat :=
  if k < extra n M * (base n M + 1) then k % (base n M + 1)
  else (k - extra n M * (base n M + 1)) % base n M

/-- **Item `k` lands on page `balancedPage` at place `balancedPlace`.** -/
theorem balanced_places {α : Type} (M : Nat) (xs : List α) (k : Nat) (inside : k < xs.length) :
    ((cutBalanced M xs)[balancedPage xs.length M k]?).bind
        (fun page => page[balancedPlace xs.length M k]?) = xs[k]? := by
  have fit := balanced_extra_le xs.length M
  unfold cutBalanced balancedPage balancedPlace
  generalize hb : base xs.length M = b at fit ⊢
  generalize he : extra xs.length M = e at fit ⊢
  have firstLen : (cut (b + 1) (xs.take (e * (b + 1)))).length = e := by
    rw [cut_length _ (show 0 < b + 1 by omega), List.length_take, Nat.min_eq_left fit]
    apply Nat.div_eq_of_lt_le
    · omega
    · rw [Nat.add_mul, Nat.one_mul]
      omega
  by_cases front : k < e * (b + 1)
  · rw [ite_eq_left front, ite_eq_left front]
    have room : k / (b + 1) < (cut (b + 1) (xs.take (e * (b + 1)))).length := by
      rw [firstLen, Nat.div_lt_iff_lt_mul (show 0 < b + 1 by omega)]
      exact front
    have inner : k < (xs.take (e * (b + 1))).length := by
      rw [List.length_take, Nat.min_eq_left fit]
      exact front
    rw [List.getElem?_append_left room,
      cut_places (b + 1) (show 0 < b + 1 by omega) (xs.take (e * (b + 1))) k inner,
      List.getElem?_take_of_lt front]
  · rw [ite_eq_right front, ite_eq_right front]
    have bpos : 0 < b := by
      rcases Nat.eq_zero_or_pos b with zero | some
      · -- with `base = 0` every item is in the first part
        have split := Nat.div_add_mod xs.length (pageTotal xs.length M)
        unfold base at hb
        unfold extra at he
        rw [hb, he, zero, Nat.mul_zero, Nat.zero_add] at split
        rw [zero, Nat.zero_add, Nat.mul_one] at front
        omega
      · exact some
    have past : (cut (b + 1) (xs.take (e * (b + 1)))).length ≤ e + (k - e * (b + 1)) / b := by
      rw [firstLen]
      exact Nat.le_add_right e _
    have inner : k - e * (b + 1) < (xs.drop (e * (b + 1))).length := by
      rw [List.length_drop]
      omega
    rw [List.getElem?_append_right past, firstLen, Nat.add_sub_cancel_left,
      cut_places b bpos (xs.drop (e * (b + 1))) (k - e * (b + 1)) inner,
      List.getElem?_drop, show e * (b + 1) + (k - e * (b + 1)) = k by omega]

/-- Fault control: the old placement is not the balanced one. With `4033` edges at fanout `64`, `cut_balanced`
puts edge `4032` on page `63` at place `62`, where the cut at `k / splitWidth` put it at place `0`. -/
theorem uniform_misplaces :
    balancedPage 4033 64 4032 = 63 ∧ balancedPlace 4033 64 4032 = 62 ∧
      4032 / splitWidth 4033 64 = 63 ∧ 4032 % splitWidth 4033 64 = 0 := by
  decide

end RTDB.Repr.CowSplit
