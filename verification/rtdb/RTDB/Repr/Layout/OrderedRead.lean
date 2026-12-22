import Init

/-!
| Port source | Theorem mapping |
| --- | --- |
| retired standalone `OrderedRead` model | `RTDB.OrderedIndex.<name>` → `RTDB.Repr.Layout.OrderedRead.<name>` for each theorem below. |
-/

set_option autoImplicit false

namespace RTDB.Repr.Layout.OrderedRead

variable {A K V : Type}

structure Order (A : Type) where
  le : A → A → Bool
  trans : ∀ a b c, le a b → le b c → le a c
  total : ∀ a b, le a b || le b a
  antisymm : ∀ a b, le a b → le b a → a = b

def mergeStreams (order : Order A) : List (List A) → List A
  | [] => []
  | stream :: rest => List.merge stream (mergeStreams order rest) order.le

theorem mergeStreams_perm (order : Order A) (streams : List (List A)) :
    (mergeStreams order streams).Perm streams.flatten := by
  induction streams with
  | nil => exact .nil
  | cons stream rest ih =>
    exact (List.merge_perm_append order.le).trans (List.Perm.append (.refl stream) ih)

theorem mergeStreams_sorted (order : Order A) (streams : List (List A))
    (sorted : ∀ stream ∈ streams, stream.Pairwise (fun a b => order.le a b = true)) :
    (mergeStreams order streams).Pairwise (fun a b => order.le a b = true) := by
  induction streams with
  | nil => exact .nil
  | cons stream rest ih =>
    refine List.pairwise_merge order.trans order.total _ _ (sorted stream (by simp)) ?_
    exact ih (fun xs hx => sorted xs (by simp [hx]))

/-- A complete tie-break makes the list with these contents and this order unique. -/
theorem mergeStreams_refines_sort (order : Order A) (streams : List (List A))
    (sorted : ∀ stream ∈ streams, stream.Pairwise (fun a b => order.le a b = true)) :
    mergeStreams order streams = streams.flatten.mergeSort order.le := by
  apply List.Perm.eq_of_pairwise (le := fun a b => order.le a b = true)
  · exact fun a b _ _ => order.antisymm a b
  · exact mergeStreams_sorted order streams sorted
  · exact List.pairwise_mergeSort order.trans order.total streams.flatten
  · exact (mergeStreams_perm order streams).trans (List.mergeSort_perm _ _).symm

def firstMatches (keep : A → Bool) (limit : Nat) (rows : List A) : List A :=
  match rows with
  | [] => []
  | row :: rest =>
    match limit with
    | 0 => []
    | limit + 1 =>
      if keep row then row :: firstMatches keep limit rest
      else firstMatches keep (limit + 1) rest

theorem firstMatches_eq_take (keep : A → Bool) (limit : Nat) (rows : List A) :
    firstMatches keep limit rows = (rows.filter keep).take limit := by
  induction rows generalizing limit with
  | nil => cases limit <;> rfl
  | cons row rows ih =>
    cases limit with
    | zero => simp [firstMatches]
    | succ n => cases h : keep row <;> simp [firstMatches, h, ih]

theorem ordered_page (order : Order A) (streams : List (List A))
    (sorted : ∀ stream ∈ streams, stream.Pairwise (fun a b => order.le a b = true))
    (keep : A → Bool) (limit : Nat) :
    firstMatches keep limit (mergeStreams order streams) =
      ((streams.flatten.mergeSort order.le).filter keep).take limit := by
  rw [firstMatches_eq_take, mergeStreams_refines_sort order streams sorted]

/-! ### Trie leaves

A trie leaf holds its rows in the leaf order (`format/src/trie/leaf_merge_step.rs` `RowRank`): IID ascending, then
the input index descending, so of two occurrences of one IID the later input comes first. The tie-break is complete,
so merging sorted inputs yields the one list with their contents in this order (Verus area `trie_leaf_merge`), and a
persisted leaf is in order once each adjacent pair is (Verus area `trie_leaf_load`). -/

/-- The leaf order over (IID, input index). -/
def leafOrder : Order (Nat × Nat) where
  le a b := decide (a.1 < b.1) || (a.1 == b.1 && decide (b.2 ≤ a.2))
  trans := by
    intro a b c first second
    simp at first second ⊢
    omega
  total := by
    intro a b
    simp
    omega
  antisymm := by
    intro a b first second
    cases a
    cases b
    simp at first second ⊢
    omega

/-- Merging leaves sorted in the leaf order gives the unique sorted list of all their occurrences. -/
theorem leaf_merge_unique (leaves : List (List (Nat × Nat)))
    (sorted : ∀ leaf ∈ leaves, leaf.Pairwise (fun a b => leafOrder.le a b = true)) :
    mergeStreams leafOrder leaves = leaves.flatten.mergeSort leafOrder.le :=
  mergeStreams_refines_sort leafOrder leaves sorted

/-- Whether each adjacent pair is in order: what persisted-leaf validation checks. -/
def adjacentOrdered (order : Order A) : List A → Bool
  | a :: b :: rest => order.le a b && adjacentOrdered order (b :: rest)
  | _ => true

/-- Checking each adjacent pair establishes the whole order. -/
theorem adjacentOrdered_sorted (order : Order A) :
    ∀ rows : List A, adjacentOrdered order rows = true → rows.Pairwise (fun a b => order.le a b = true)
  | [], _ => .nil
  | [a], _ => List.pairwise_singleton _ a
  | a :: b :: rest, checked => by
    simp only [adjacentOrdered, Bool.and_eq_true] at checked
    have tail := adjacentOrdered_sorted order (b :: rest) checked.2
    refine List.Pairwise.cons ?_ tail
    intro c member
    rcases List.mem_cons.mp member with rfl | later
    · exact checked.1
    · exact order.trans a b c checked.1 (List.rel_of_pairwise_cons tail later)

/-- Control: two occurrences of one IID out of index order fail the check. -/
theorem stale_occurrence_first_refused : adjacentOrdered leafOrder [(1, 0), (1, 1)] = false := by
  decide

/-- A keyset continuation compares the full order key at the same basis. -/
theorem continuation (order : Order A) (front tail : List A) (last : A)
    (before : ∀ row ∈ front, order.le row last = true)
    (after : ∀ row ∈ tail, order.le row last = false) :
    (front ++ tail).filter (fun row => !order.le row last) = tail := by
  have hp : front.filter (fun row => !order.le row last) = [] := by
    induction front with
    | nil => rfl
    | cons row rows ih =>
      simp [before row (by simp), ih (fun row hr => before row (by simp [hr]))]
  have ht : tail.filter (fun row => !order.le row last) = tail := by
    induction tail with
    | nil => rfl
    | cons row rows ih =>
      simp [after row (by simp), ih (fun row hr => after row (by simp [hr]))]
  simp [List.filter_append, hp, ht]

/-- The finite ordered key domain includes gaps, whose observed value is none. -/
def inspected (read : K → Option V) (limit : Nat) : List K → List K
  | [] => []
  | key :: rest =>
    match limit with
    | 0 => []
    | limit + 1 =>
      key :: inspected read (if (read key).isSome then limit else limit + 1) rest

theorem witnessed_prefix (before after : K → Option V) (keys : List K) (limit : Nat)
    (agreement : ∀ key ∈ inspected before limit keys, before key = after key) :
    (keys.filterMap before).take limit = (keys.filterMap after).take limit := by
  induction keys generalizing limit with
  | nil => cases limit <;> rfl
  | cons key keys ih =>
    cases limit with
    | zero => simp
    | succ n =>
      have same : before key = after key := agreement key (by simp [inspected])
      cases hb : before key with
      | none =>
        have ha : after key = none := same.symm.trans hb
        simp only [List.filterMap_cons, hb, ha]
        exact ih (n + 1) (fun x hx => agreement x (by simp [inspected, hb, hx]))
      | some value =>
        have ha : after key = some value := same.symm.trans hb
        simp only [List.filterMap_cons, hb, ha, List.take_succ_cons]
        exact congrArg (List.cons value)
          (ih n (fun x hx => agreement x (by simp [inspected, hb, hx])))

def observation (rows : List V) (limit : Nat) : List V × Bool :=
  (rows.take limit, decide (limit < rows.length))

/-- The witness through the first lookahead covers page rows, exhaustion, and hasMore. -/
theorem page_and_more_refine (before after : K → Option V) (keys : List K) (limit : Nat)
    (agreement : ∀ key ∈ inspected before (limit + 1) keys, before key = after key) :
    observation (keys.filterMap before) limit = observation (keys.filterMap after) limit := by
  have h := witnessed_prefix before after keys (limit + 1) agreement
  have hp := congrArg (List.take limit) h
  have hl := congrArg List.length h
  simp only [List.take_take, Nat.min_eq_left (Nat.le_succ limit)] at hp
  simp only [List.length_take] at hl
  have hm : (limit < (keys.filterMap before).length) = (limit < (keys.filterMap after).length) := by
    apply propext
    omega
  simp [observation, hp, hm]

#print axioms mergeStreams_perm
#print axioms mergeStreams_sorted
#print axioms mergeStreams_refines_sort
#print axioms firstMatches_eq_take
#print axioms ordered_page
#print axioms continuation
#print axioms witnessed_prefix
#print axioms page_and_more_refine

end RTDB.Repr.Layout.OrderedRead
