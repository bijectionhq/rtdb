import RTDB.Transaction.Instant

set_option autoImplicit false

namespace RTDB.Read.Instant

open RTDB.Transaction.Instant

/-- The order on the selected map is the order of its signed microsecond keys. -/
def predecessor (present : Int → Prop) (t x : Int) : Prop :=
  present x ∧ x ≤ t ∧ ∀ y, present y → y ≤ t → y ≤ x

def horizon (present : Int → Prop) (t x : Int) : Prop :=
  present x ∧ t < x ∧ ∀ y, present y → t < y → x ≤ y

/-- A new visible start wins precisely when no strictly closer start blocks it.
Equality counts because replacing a start changes its origin. -/
theorem insertion_predecessor (p : Int → Prop) (t x : Int) :
    predecessor (fun y => y = x ∨ p y) t x ↔
      x ≤ t ∧ ¬ ∃ y, p y ∧ x < y ∧ y ≤ t := by
  constructor
  · intro h
    refine ⟨h.2.1, ?_⟩
    rintro ⟨y, hy, hx, ht⟩
    have := h.2.2 y (Or.inr hy) ht
    omega
  · rintro ⟨ht, gap⟩
    refine ⟨Or.inl rfl, ht, ?_⟩
    rintro y (rfl | hy) hyt
    · exact Int.le_refl _
    · have : ¬ x < y := fun h => gap ⟨y, hy, h, hyt⟩
      omega

theorem insertion_horizon (p : Int → Prop) (t x : Int) :
    horizon (fun y => y = x ∨ p y) t x ↔
      t < x ∧ ¬ ∃ y, p y ∧ t < y ∧ y < x := by
  constructor
  · intro h
    refine ⟨h.2.1, ?_⟩
    rintro ⟨y, hy, ht, hx⟩
    have := h.2.2 y (Or.inr hy) ht
    omega
  · rintro ⟨ht, gap⟩
    refine ⟨Or.inl rfl, ht, ?_⟩
    rintro y (rfl | hy) hyt
    · exact Int.le_refl _
    · have : ¬ y < x := fun h => gap ⟨y, hy, hyt, h⟩
      omega

theorem predecessor_unique {p : Int → Prop} {t x y : Int}
    (a : predecessor p t x) (b : predecessor p t y) : x = y :=
  Int.le_antisymm (b.2.2 x a.1 a.2.1) (a.2.2 y b.1 b.2.1)

theorem horizon_unique {p : Int → Prop} {t x y : Int}
    (a : horizon p t x) (b : horizon p t y) : x = y :=
  Int.le_antisymm (a.2.2 y b.1 b.2.1) (b.2.2 x a.1 a.2.1)

/-- The policy includes the staged reduction, expiry, closure and reader labels.
The outer option represents cut refusal and never supplies a vacant input. -/
theorem present_at_cut {α : Type} (v : Logkeeper.Catalog.CutView.View)
    (s : List (Commit α)) (policy : Int → Option α → Prop)
    (hf : v.floor ≤ v.cut) (hh : v.cut ≤ v.head) (t x : Int) :
    let visible := fun i => ∃ a, live i v s = some a ∧ policy i a
    let folded := fun i => policy i (((history i).readCut Commit.version v.cut s) none)
    (predecessor visible t x ∨ horizon visible t x) ↔
      (predecessor folded t x ∨ horizon folded t x) := by
  have eq : (fun i => ∃ a, live i v s = some a ∧ policy i a) =
      (fun i => policy i (((history i).readCut Commit.version v.cut s) none)) := by
    funext i
    simp [live_at_cut i v s hf hh]
  dsimp only
  rw [eq]

theorem same_first_page_can_hide_changed_horizon :
    predecessor (fun x => x = 5 ∨ x = 20) 10 5 ∧
    predecessor (fun x => x = 5 ∨ x = 15 ∨ x = 20) 10 5 ∧
    horizon (fun x => x = 5 ∨ x = 20) 10 20 ∧
    ¬ horizon (fun x => x = 5 ∨ x = 15 ∨ x = 20) 10 20 := by
  unfold predecessor horizon
  constructor
  · exact ⟨Or.inl rfl, by decide, by intro y h hy; omega⟩
  constructor
  · exact ⟨Or.inl rfl, by decide, by intro y h hy; omega⟩
  constructor
  · exact ⟨Or.inr rfl, by decide, by intro y h hy; omega⟩
  · intro h
    have := h.2.2 15 (Or.inr (Or.inl rfl)) (by decide)
    omega

end RTDB.Read.Instant
