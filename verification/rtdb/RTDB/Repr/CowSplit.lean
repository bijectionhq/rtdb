import Std

set_option autoImplicit false

/-!
# RTDB.Repr.CowSplit

How the copy-on-write writer (`cow-tree` `Writer::leaves` and `Writer::branches`) cuts a run of items into pages.

* `ceilDiv`, `pageTotal`, `splitWidth`: the width each page takes, `split_step.rs` `rounded_up`, `page_total` and
  `split_width` (link area `cow_split`). `splitWidth_eq` writes it as Bijection's `Theory.CowLayout.splitWidth` does,
  so the layout that theory shows optimal is this one.
* `cut`: `cut_pages`, `w` items per page in order, whose Verus contract (area `cow_split`) says page `i` holds the
  items from `i * w` up to `(i + 1) * w`. `cut_places`: item `k` lands on page `k / w` at place `k % w`, Bijection's
  `CowLayout.cowPage`.
* `balancedSize`: `split_step.rs` `cut_balanced`, the cut the writer runs since 22 Dec. Page `p` of a run of `n`
  takes `n / pages + 1` items for the first `n % pages` pages and `n / pages` after, over `pageTotal n M` pages
  (link `balanced_size`). `balancedSize_within`: every page takes between `n / pages` and `splitWidth n M`. `cut`
  and `cut_places` above describe the cut at `k / w` the writer ran before; Bijection's `CowLayout.rtdb_page` owes
  its restatement for the balanced cut.
-/

namespace RTDB.Repr.CowSplit

/-- `ceil(n / d)`, and nothing for an empty bound. -/
def ceilDiv (n d : Nat) : Nat :=
  if d = 0 then 0 else n / d + if n % d = 0 then 0 else 1

/-- The fewest pages of at most `M` items that hold `n` items, and at least one. -/
def pageTotal (n M : Nat) : Nat :=
  if ceilDiv n M ≤ 1 then 1 else ceilDiv n M

/-- The items per page when `n` items are spread evenly over `pageTotal n M` pages. -/
def splitWidth (n M : Nat) : Nat :=
  ceilDiv n (pageTotal n M)

theorem ceilDiv_eq (n d : Nat) (pos : 0 < d) : ceilDiv n d = (n + d - 1) / d := by
  have split := Nat.div_add_mod n d
  have small := Nat.mod_lt n pos
  unfold ceilDiv
  rw [ite_eq_right (Nat.pos_iff_ne_zero.mp pos)]
  generalize n / d = q at split ⊢
  generalize n % d = r at split small ⊢
  have swap := Nat.mul_comm q d
  symm
  by_cases exact : r = 0
  · rw [ite_eq_left exact, Nat.add_zero]
    apply Nat.div_eq_of_lt_le
    · omega
    · simp only [Nat.succ_mul]
      omega
  · rw [ite_eq_right exact]
    apply Nat.div_eq_of_lt_le
    · simp only [Nat.add_mul, Nat.one_mul]
      omega
    · simp only [Nat.succ_mul]
      omega

/-- **The writer's width is the balanced split** of Bijection's `Theory.CowLayout.splitWidth`. -/
theorem splitWidth_eq (n M : Nat) (pos : 0 < M) :
    splitWidth n M = (n + max ((n + M - 1) / M) 1 - 1) / max ((n + M - 1) / M) 1 := by
  have total : pageTotal n M = max ((n + M - 1) / M) 1 := by
    unfold pageTotal
    rw [ceilDiv_eq n M pos, Nat.max_def]
  unfold splitWidth
  rw [total, ceilDiv_eq n _ (Nat.lt_of_lt_of_le Nat.one_pos (Nat.le_max_right _ _))]

/-- `cut_pages` with room for `fuel` pages: `w` items per page, in order. -/
def cutN {α : Type} (w : Nat) : Nat → List α → List (List α)
  | 0, _ => []
  | _ + 1, [] => []
  | fuel + 1, x :: rest => (x :: rest).take w :: cutN w fuel ((x :: rest).drop w)

/-- `cut_pages`: a list of `n` items needs at most `n` pages. -/
def cut {α : Type} (w : Nat) (xs : List α) : List (List α) :=
  cutN w xs.length xs

theorem cutN_places {α : Type} (w : Nat) (pos : 0 < w) : ∀ (fuel : Nat) (xs : List α) (k : Nat),
    k < xs.length → k / w < fuel → ((cutN w fuel xs)[k / w]?).bind (fun page => page[k % w]?) = xs[k]?
  | 0, _, _, _, room => absurd room (Nat.not_lt_zero _)
  | _ + 1, [], _, inside, _ => absurd inside (Nat.not_lt_zero _)
  | fuel + 1, x :: rest, k, inside, room => by
    rw [cutN]
    by_cases first : k < w
    · rw [Nat.div_eq_of_lt first, Nat.mod_eq_of_lt first]
      simp [List.getElem?_take_of_lt first]
    · have le : w ≤ k := Nat.le_of_not_lt first
      have later : (k - w) / w < fuel := by
        rw [Nat.div_eq_sub_div pos le] at room
        omega
      rw [Nat.div_eq_sub_div pos le, Nat.mod_eq_sub_mod le, List.getElem?_cons_succ,
        cutN_places w pos fuel ((x :: rest).drop w) (k - w) (by rw [List.length_drop]; omega) later,
        List.getElem?_drop, show w + (k - w) = k by omega]

/-- **Item `k` lands on page `k / w`**, at place `k % w` (Bijection's `CowLayout.cowPage`). -/
theorem cut_places {α : Type} (w : Nat) (pos : 0 < w) (xs : List α) (k : Nat) (inside : k < xs.length) :
    ((cut w xs)[k / w]?).bind (fun page => page[k % w]?) = xs[k]? :=
  cutN_places w pos xs.length xs k inside (Nat.lt_of_le_of_lt (Nat.div_le_self k w) inside)

/-- The items page `p` takes when `n` items are cut evenly over `pageTotal n M` pages (`split_step.rs`
`balanced_size`, link area `cow_split`): one more than `n / pages` for the first `n % pages` pages. -/
def balancedSize (n M p : Nat) : Nat :=
  n / pageTotal n M + if p < n % pageTotal n M then 1 else 0

/-- **No page of the even cut takes fewer than `n / pages` items or more than `splitWidth n M`.** -/
theorem balancedSize_within (n M p : Nat) :
    n / pageTotal n M ≤ balancedSize n M p ∧ balancedSize n M p ≤ splitWidth n M := by
  have total : 0 < pageTotal n M := by
    unfold pageTotal
    split <;> omega
  have nonzero : pageTotal n M ≠ 0 := by omega
  unfold balancedSize splitWidth ceilDiv
  simp only [nonzero, ite_false]
  generalize n / pageTotal n M = q
  generalize n % pageTotal n M = r
  split <;> split <;> omega

/-- A run shorter than a page is one page that holds all of it. -/
theorem a_short_run_is_one_page : splitWidth 3 2048 = 3 ∧ pageTotal 3 2048 = 1 := by decide

#print axioms splitWidth_eq
#print axioms cut_places
#print axioms balancedSize_within

end RTDB.Repr.CowSplit
