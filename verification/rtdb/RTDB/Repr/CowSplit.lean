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
* `tailCut`: `settle` (`split_step.rs`, Verus area `cow_split`), how a branch's children become pages. When the cut
  leaves a single child at the end, that child and the full page before it are re-cut after `tailCut w` of their
  `w + 1`. `tailCut_two`: both pages then hold between two and `w` children once `w ≥ 3`, which Verus
  `lone_tail_width` proves of every such cut at `MAX_FANOUT`, so no published branch page holds a single child.
  Fault control `tail_needs_three`: at `w = 2` the second page would hold one.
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

/-- Where the writer re-cuts a full page of `w` children and the single child left over after it (`split_step.rs`
`tail_cut`, link area `cow_split`): the first page takes `w / 2 + 1` of the `w + 1`, the second the rest. -/
def tailCut (w : Nat) : Nat := w / 2 + 1

/-- **Both re-cut pages hold at least two children and at most `w`** once a page is at least three wide. -/
theorem tailCut_two (w : Nat) (wide : 3 ≤ w) :
    2 ≤ tailCut w ∧ tailCut w ≤ w ∧ 2 ≤ w + 1 - tailCut w ∧ w + 1 - tailCut w ≤ w := by
  unfold tailCut
  omega

/-- Fault control: at width two the second re-cut page would hold a single child, so `tailCut_two` needs its
`3 ≤ w`, which `lone_tail_width` supplies. -/
theorem tail_needs_three : 2 + 1 - tailCut 2 = 1 := by decide

/-- A run shorter than a page is one page that holds all of it. -/
theorem a_short_run_is_one_page : splitWidth 3 2048 = 3 ∧ pageTotal 3 2048 = 1 := by decide

#print axioms splitWidth_eq
#print axioms cut_places
#print axioms tailCut_two

end RTDB.Repr.CowSplit
