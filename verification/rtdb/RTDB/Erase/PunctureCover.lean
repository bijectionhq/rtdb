import Std

/-!
# A stored keyring derives no page it punctured

A keyring holds the seeds of disjoint subtrees over its `2 ^ 32` leaves and records the subtrees it punctured. A node
derives exactly the leaves whose top `depth` bits are its prefix (`ggm::path::holds`).
`ggm::Cover::excludes` maps each subtree to its range of leaf indices (`ggm::path::leaves`) and
`ggm::apart::apart` checks the ranges. `format::seal` and `format::decode` both require that check, so no keyring is
stored or read whose cover derives a recorded puncture (`no_node_derives_a_punctured_leaf`).
-/

namespace RTDB.Erase.PunctureCover

/-- The leaf depth, `ggm::DEPTH`. -/
def depth : Nat := 32

structure Subtree where
  depth : Nat
  pre : Nat

/-- The number of leaves of a subtree. -/
def Subtree.width (s : Subtree) : Nat := 2 ^ (PunctureCover.depth - s.depth)

/-- `ggm::path::holds` for a leaf: shifting its index right by the remaining depth gives the prefix. -/
def Subtree.Derives (s : Subtree) (leaf : Nat) : Prop := leaf / s.width = s.pre

/-- `ggm::path::leaves`. -/
def Subtree.InSpan (s : Subtree) (leaf : Nat) : Prop := s.width * s.pre ≤ leaf ∧ leaf < s.width * s.pre + s.width

/-- `apart::disjoint` on the leaves of two subtrees, bound by the link area `puncture_cover`. -/
def Disjoint (a b : Subtree) : Prop :=
  a.width * a.pre + a.width ≤ b.width * b.pre ∨ b.width * b.pre + b.width ≤ a.width * a.pre

theorem width_pos (s : Subtree) : 0 < s.width := Nat.pow_pos (by decide)

/-- Every leaf a subtree derives lies in its span. -/
theorem derives_in_span {s : Subtree} {leaf : Nat} (h : s.Derives leaf) : s.InSpan leaf := by
  have split := Nat.div_add_mod leaf s.width
  have rest := Nat.mod_lt leaf (width_pos s)
  unfold Subtree.Derives at h
  rw [h] at split
  unfold Subtree.InSpan
  omega

/-- **An accepted keyring derives no punctured leaf.** `accepted` is what `apart` establishes for every node of the cover
and every recorded puncture. -/
theorem no_node_derives_a_punctured_leaf {cover punctures : List Subtree}
    (accepted : ∀ node ∈ cover, ∀ gone ∈ punctures, Disjoint node gone)
    {gone : Subtree} (recorded : gone ∈ punctures) {leaf : Nat} (inside : gone.Derives leaf) :
    ∀ node ∈ cover, ¬ node.Derives leaf := by
  intro node hnode derives
  have hn := derives_in_span derives
  have hg := derives_in_span inside
  unfold Subtree.InSpan at hn hg
  have apart := accepted node hnode gone recorded
  unfold Disjoint at apart
  omega

/-- Punctures are never withdrawn, so a page punctured in one revision is underivable from every later accepted one. -/
theorem punctured_in_every_later_revision {cover earlier later : List Subtree}
    (kept : ∀ gone ∈ earlier, gone ∈ later)
    (accepted : ∀ node ∈ cover, ∀ gone ∈ later, Disjoint node gone)
    {gone : Subtree} (recorded : gone ∈ earlier) {leaf : Nat} (inside : gone.Derives leaf) :
    ∀ node ∈ cover, ¬ node.Derives leaf :=
  no_node_derives_a_punctured_leaf accepted (kept gone recorded) inside

/-- **Overlapping nodes would defeat a puncture.** Removing the root node still leaves a second node that derives the
leaf, which is why the check also refuses a cover that overlaps itself. -/
theorem overlapping_nodes_survive_a_puncture :
    (⟨0, 0⟩ : Subtree).Derives 0 ∧ (⟨1, 0⟩ : Subtree).Derives 0 ∧ ¬ Disjoint ⟨0, 0⟩ ⟨1, 0⟩ := by
  refine ⟨by unfold Subtree.Derives; decide, by unfold Subtree.Derives; decide, ?_⟩
  unfold Disjoint Subtree.width PunctureCover.depth
  decide

end RTDB.Erase.PunctureCover
