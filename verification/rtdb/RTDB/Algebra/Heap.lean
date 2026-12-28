/-!
# The least head of a binary heap

The laws of `rust/crates/storage-encoding/src/algebra/heap.rs`, which every merge of ordered runs calls (Verus area `algebra`).
They hold for any total preorder. `RTDB.Repr.Heap` states what a merge emits that always takes a least head.
-/

namespace RTDB.Algebra

variable {α κ : Type _}

/-- Any two keys compare, and the comparison is transitive. Equal ranks may be told apart by nothing. -/
structure Lawful (noLater : κ → κ → Prop) : Prop where
  total : ∀ a b, noLater a b ∨ noLater b a
  chained : ∀ a b c, noLater a b → noLater b c → noLater a c

theorem Lawful.refl {noLater : κ → κ → Prop} (law : Lawful noLater) (a : κ) : noLater a a :=
  (law.total a a).elim id id

/-- Heads compare by their keys as lawfully as the keys do. -/
theorem Lawful.byKey {noLater : κ → κ → Prop} (law : Lawful noLater) (key : α → κ) :
    Lawful (fun a b => noLater (key a) (key b)) :=
  ⟨fun a b => law.total (key a) (key b), fun a b c => law.chained (key a) (key b) (key c)⟩

theorem nat_is_lawful : Lawful (fun a b : Nat => a ≤ b) :=
  ⟨Nat.le_total, fun _ _ _ => Nat.le_trans⟩

def parent (child : Nat) : Nat := (child - 1) / 2

theorem parent_le (child : Nat) : parent child ≤ child := by
  unfold parent
  omega

theorem parent_lt {child : Nat} (below : 0 < child) : parent child < child := by
  unfold parent
  omega

/-- Every head from `start` on stands no later than its children. -/
def OrderedFrom (noLater : α → α → Prop) (heads : List α) (start : Nat) : Prop :=
  ∀ (child : Nat) (h : child < heads.length), 0 < child → start ≤ parent child →
    noLater (heads[parent child]'(Nat.lt_of_le_of_lt (parent_le child) h)) heads[child]

/-- `head` stands no later than any of `heads`. -/
def Least (noLater : α → α → Prop) (head : α) (heads : List α) : Prop :=
  ∀ other ∈ heads, noLater head other

theorem root_is_no_later {noLater : α → α → Prop} (law : Lawful noLater) {heads : List α}
    (ordered : OrderedFrom noLater heads 0) (i : Nat) (h : i < heads.length) :
    noLater (heads[0]'(Nat.lt_of_le_of_lt (Nat.zero_le i) h)) heads[i] := by
  induction i using Nat.strongRecOn with
  | ind i ih =>
    rcases Nat.eq_zero_or_pos i with root | below
    · subst root
      exact law.refl _
    · exact law.chained _ _ _
        (ih (parent i) (parent_lt below) (Nat.lt_of_le_of_lt (parent_le i) h))
        (ordered i h below (Nat.zero_le _))

/-- The head at the root is a least one. -/
theorem root_is_least {noLater : α → α → Prop} (law : Lawful noLater) {heads : List α}
    (ordered : OrderedFrom noLater heads 0) (some_head : 0 < heads.length) :
    Least noLater (heads[0]'some_head) heads := by
  intro other member
  obtain ⟨i, h, rfl⟩ := List.getElem_of_mem member
  exact root_is_no_later law ordered i h

/-- A bound on every head does not depend on where the heap keeps it. -/
theorem least_survives {noLater : α → α → Prop} {head : α} {before after : List α}
    (least : Least noLater head before) (same : before.Perm after) : Least noLater head after :=
  fun other member => least other (same.mem_iff.mpr member)

/-- The heads after the least one leaves and its run offers `next`. -/
def succeeded (others : List α) : Option α → List α
  | none => others
  | some follower => follower :: others

/-- When a run offers nothing before the head it follows, the head taken stands no later than any head that is left. -/
theorem a_step_never_falls {noLater : α → α → Prop} {head : α} {others : List α} {next : Option α}
    (least : Least noLater head (head :: others)) (continues : ∀ follower, next = some follower → noLater head follower) :
    Least noLater head (succeeded others next) := by
  intro other member
  cases next with
  | none => exact least other (List.mem_cons_of_mem _ member)
  | some follower =>
    rcases List.mem_cons.mp member with same | kept
    · subst same
      exact continues _ rfl
    · exact least other (List.mem_cons_of_mem _ kept)

/-- Control: any two of these numbers compare, but the comparison is not transitive. -/
def near (a b : Nat) : Prop := b ≤ a + 1

/-- Control: without transitivity the root of an ordered heap need not be a least head. -/
theorem an_order_that_does_not_chain_has_no_least_root :
    (∀ a b, near a b ∨ near b a) ∧ OrderedFrom near [0, 1, 1, 2] 0 ∧ ¬ Least near 0 [0, 1, 1, 2] := by
  refine ⟨fun a b => ?_, ?_, fun least => ?_⟩
  · unfold near
    omega
  · intro child h below _
    have bound : child < 4 := h
    have which : child = 1 ∨ child = 2 ∨ child = 3 := by omega
    rcases which with rfl | rfl | rfl
    · exact (Nat.le_refl 1 : 1 ≤ 0 + 1)
    · exact (Nat.le_refl 1 : 1 ≤ 0 + 1)
    · exact (Nat.le_refl 2 : 2 ≤ 1 + 1)
  · have two : 2 ≤ 0 + 1 := least 2 (by simp)
    omega

end RTDB.Algebra
