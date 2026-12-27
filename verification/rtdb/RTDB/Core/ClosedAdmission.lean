set_option autoImplicit false

/-!
# Closing admission and settling the admitted prefix

Fix one retirement scope, and index the occurrences of a grant in it. A replay, restore or renewal that can create a
fresh right is another occurrence.

Positions order the authority decisions, including the first closed one. They need neither a global clock nor an order
on unrelated keys. `conflicts i` means an effective grant that touches the scope. `settled i` must cover all uses by
that grant through retirement, including detached work. The law does not infer a provider outcome from silence and does
not authorize deletion.

* `retired`: every conflicting grant came before the fence and is settled.
* `sealed_excludes`: a closed state that every later transition keeps excludes the grants from the fence on.

Lean was not run on this file.
-/

namespace RTDB.Core.ClosedAdmission

theorem before_fence {admit fence : Nat} {conflicts : Prop}
    (exclude : fence ≤ admit → ¬ conflicts) (live : conflicts) : admit < fence :=
  Nat.lt_of_not_ge (fun late => exclude late live)

theorem retired {I : Type} {admit : I → Nat} {conflicts : I → Prop} {settled : I → Prop} {fence : Nat}
    (exclude : ∀ i, fence ≤ admit i → ¬ conflicts i)
    (drain : ∀ i, admit i < fence → conflicts i → settled i)
    (i : I) (live : conflicts i) : admit i < fence ∧ settled i := by
  have prior := before_fence (exclude i) live
  exact ⟨prior, drain i prior live⟩

/-- The induction includes crashes and replay transitions. -/
theorem still_closed {closed : Nat → Prop} {fence now : Nat}
    (atFence : closed fence) (preserve : ∀ p, closed p → closed (p + 1))
    (later : fence ≤ now) : closed now := by
  induction later with
  | refl => exact atFence
  | step _ ih => exact preserve _ ih

/-- A terminal seal, preserved by each subsequent transition including
recovery, suffices when every conflicting grant tests the same authority at
commit. The test may concern an older generation if it still aliases. -/
theorem sealed_excludes {closed : Nat → Prop} {fence admit : Nat} {conflicts : Prop}
    (atFence : closed fence) (step : ∀ p, closed p → closed (p + 1))
    (gate : conflicts → ¬ closed admit) (late : fence ≤ admit) : ¬ conflicts :=
  fun live => gate live (still_closed atFence step late)

/-- Negative control: a grant at the fence that nothing excludes is a conflict that did not come before it. -/
example : ¬ ∀ (admit fence : Nat) (conflicts : Prop), conflicts → admit < fence :=
  fun all => Nat.lt_irrefl 0 (all 0 0 True trivial)

end RTDB.Core.ClosedAdmission
