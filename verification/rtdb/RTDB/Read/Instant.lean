import RTDB.Transaction.Instant

set_option autoImplicit false

namespace RTDB.Read.Instant

open RTDB.Transaction.Instant

namespace Range

variable {α : Type}

/-- Entries include origin and attachments. A vacancy is an observed none.
Both sides have already resolved edits and policy at their respective cuts. -/
def agrees (a b : Int → Option α) (lo hi : Int) : Prop :=
  ∀ i, lo ≤ i → i ≤ hi → a i = b i

theorem split_join (a b : Int → Option α) (lo mid hi : Int)
    (left : lo ≤ mid) (right : mid ≤ hi) :
    agrees a b lo hi ↔ agrees a b lo (mid - 1) ∧ agrees a b mid hi := by
  constructor
  · intro h
    exact ⟨fun i l r => h i l (by omega), fun i l r => h i (by omega) r⟩
  · rintro ⟨l, r⟩ i low high
    by_cases h : i < mid
    · exact l i low (by omega)
    · exact r i (by omega) high

def depends (a : Int → Option α) (attached : α → Prop) (lo hi : Int) : Prop :=
  ∃ i x, lo ≤ i ∧ i ≤ hi ∧ a i = some x ∧ attached x

theorem custody_join (a : Int → Option α) (attached : α → Prop) (lo mid hi : Int)
    (left : lo ≤ mid) (right : mid ≤ hi) :
    depends a attached lo hi ↔
      depends a attached lo (mid - 1) ∨ depends a attached mid hi := by
  constructor
  · rintro ⟨i, x, l, r, hx, hu⟩
    by_cases h : i < mid
    · exact Or.inl ⟨i, x, l, by omega, hx, hu⟩
    · exact Or.inr ⟨i, x, by omega, r, hx, hu⟩
  · rintro (⟨i, x, l, r, hx, hu⟩ | ⟨i, x, l, r, hx, hu⟩)
    · exact ⟨i, x, l, by omega, hx, hu⟩
    · exact ⟨i, x, by omega, r, hx, hu⟩

/-- A point replacement and a span removal are the same overwrite law.
Only the surviving exterior can still distinguish the old maps. -/
def overwrite (a : Int → Option α) (first last : Int) (value : Option α) (i : Int) :=
  if first ≤ i ∧ i ≤ last then value else a i

theorem update (a b : Int → Option α) (first last lo hi : Int) (value : Option α) :
    agrees (overwrite a first last value) (overwrite b first last value) lo hi ↔
      ∀ i, lo ≤ i → i ≤ hi → ¬ (first ≤ i ∧ i ≤ last) → a i = b i := by
  constructor
  · intro h i l r outside
    simpa [overwrite, outside] using h i l r
  · intro h i l r
    by_cases inside : first ≤ i ∧ i ≤ last
    · simp [overwrite, inside]
    · simpa [overwrite, inside] using h i l r inside

theorem missed_seam :
    let a := fun _ : Int => (none : Option Nat)
    let b := fun i : Int => if i = 0 then some 1 else (none : Option Nat)
    agrees a b (-1) (-1) ∧ agrees a b 1 1 ∧ ¬ agrees a b (-1) 1 := by
  dsimp only
  refine ⟨?_, ?_, ?_⟩
  · intro i l r
    simp [show i ≠ 0 by omega]
  · intro i l r
    simp [show i ≠ 0 by omega]
  · intro h
    have impossible := h 0 (by decide) (by decide)
    simp at impossible

/-- A nonempty run carries one exact attachment set. The stored expiry is a
lower bound on every finite expiry. The label guard covers the whole run,
including the unrestricted and place-governed cases. -/
theorem admitted_run (rows : List α) (nonempty : rows ≠ [])
    (allowed live : α → Bool) (expiry : α → Option Int)
    (units : α → Nat → Prop) (common : Nat → Prop)
    (now floor : Int) (before : now < floor)
    (labels : ∀ x ∈ rows, allowed x = true)
    (lifetimes : ∀ x ∈ rows, live x = true)
    (bound : ∀ x ∈ rows, ∀ t, expiry x = some t → floor ≤ t)
    (same : ∀ x ∈ rows, units x = common)
    (openUnit : Nat → Prop) (unclosed : ∀ u, common u → openUnit u) :
    let visible := fun x => allowed x && live x &&
      (match expiry x with | none => true | some t => decide (now < t))
    rows.filter visible = rows ∧
      (∀ u, (∃ x ∈ rows.filter visible, units x u) ↔ common u) ∧
      (∀ x ∈ rows, ∀ u, units x u → openUnit u) := by
  intro visible
  have keep : rows.filter visible = rows := by
    apply List.filter_eq_self.mpr
    intro x hx
    cases h : expiry x with
    | none => simp [visible, labels x hx, lifetimes x hx, h]
    | some t =>
      have lower := bound x hx t h
      simp [visible, labels x hx, lifetimes x hx, h, show now < t by omega]
  rw [keep]
  refine ⟨rfl, ?_, ?_⟩
  · intro u
    constructor
    · rintro ⟨x, hx, hu⟩
      simpa only [same x hx] using hu
    · intro hu
      obtain ⟨x, hx⟩ := List.exists_mem_of_ne_nil rows nonempty
      exact ⟨x, hx, by rw [same x hx]; exact hu⟩
  · intro x hx u hu
    apply unclosed u
    simpa only [same x hx] using hu

/-- Once a real selected anchor has been located, the prefix cannot
change either delivery or the single visible lookahead. -/
theorem anchored_page (prior page rest : List α) (anchor next : α) :
    let selected := prior ++ (anchor :: (page ++ (next :: rest)))
    let remaining := selected.drop (prior.length + 1)
    remaining.take page.length = page ∧ remaining.drop page.length = next :: rest := by
  have skip : ∀ xs : List α, (xs ++ (anchor :: (page ++ (next :: rest)))).drop
      (xs.length + 1) = page ++ (next :: rest) := by
    intro xs
    induction xs with
    | nil => rfl
    | cons x xs ih => exact ih
  dsimp only
  rw [skip]
  clear skip
  induction page with
  | nil => exact ⟨rfl, rfl⟩
  | cons x xs ih =>
    exact ⟨congrArg (List.cons x) ih.1, ih.2⟩

/-- Recording must include units on both sides of the delivered page,
including any tail past the lookahead. -/
theorem page_custody (prior page rest : List α) (attached : α → Prop) :
    (∃ x ∈ prior ++ (page ++ rest), attached x) ↔
      (∃ x ∈ prior, attached x) ∨ (∃ x ∈ page, attached x) ∨ (∃ x ∈ rest, attached x) := by
  constructor
  · rintro ⟨x, hx, hu⟩
    rcases List.mem_append.mp hx with before | later
    · exact Or.inl ⟨x, before, hu⟩
    rcases List.mem_append.mp later with here | after
    · exact Or.inr (Or.inl ⟨x, here, hu⟩)
    · exact Or.inr (Or.inr ⟨x, after, hu⟩)
  · rintro (⟨x, hx, hu⟩ | ⟨x, hx, hu⟩ | ⟨x, hx, hu⟩)
    · exact ⟨x, List.mem_append.mpr (Or.inl hx), hu⟩
    · exact ⟨x, List.mem_append.mpr (Or.inr (List.mem_append.mpr (Or.inl hx))), hu⟩
    · exact ⟨x, List.mem_append.mpr (Or.inr (List.mem_append.mpr (Or.inr hx))), hu⟩

end Range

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

/-- A chain is restricted to creations at or before the cut.
Admission masks the previous slot at every replacement, and masks are monotone.
Even if the newest slot is itself masked, filtering cannot reveal an older slot. -/
theorem latest_slot {created masked : Nat → Prop} {last : Nat}
    (member : created last) (latest : ∀ v, created v → v ≤ last)
    (replaced : ∀ v, created v → v < last → masked v) (v : Nat) :
    (created v ∧ ¬ masked v) ↔ (v = last ∧ ¬ masked last) := by
  constructor
  · rintro ⟨hv, live⟩
    have le := latest v hv
    have ge : ¬ v < last := fun lt => live (replaced v hv lt)
    have eq : v = last := by omega
    exact ⟨eq, eq ▸ live⟩
  · rintro ⟨rfl, live⟩
    exact ⟨member, live⟩

/-- After rejecting a candidate, the next reverse probe loses no visible predecessor. -/
theorem seek_before (p : Int → Prop) (t k x : Int) (le : k ≤ t)
    (gap : ∀ y, k ≤ y → y ≤ t → ¬ p y) :
    predecessor p t x ↔ predecessor p (k - 1) x := by
  have below : ∀ y, p y → y ≤ t → y ≤ k - 1 := by
    intro y hy ht
    have : ¬ k ≤ y := fun h => gap y h ht hy
    omega
  constructor
  · intro h
    exact ⟨h.1, below x h.1 h.2.1, fun y hy hyt => h.2.2 y hy (by omega)⟩
  · intro h
    have hx := h.2.1
    exact ⟨h.1, by omega, fun y hy hyt => h.2.2 y hy (below y hy hyt)⟩

/-- The strict horizon advances past an invisible run, including its last key. -/
theorem seek_after (p : Int → Prop) (t k x : Int) (le : t ≤ k)
    (gap : ∀ y, t < y → y ≤ k → ¬ p y) :
    horizon p t x ↔ horizon p k x := by
  have above : ∀ y, p y → t < y → k < y := by
    intro y hy ht
    have : ¬ y ≤ k := fun h => gap y ht h hy
    omega
  constructor
  · intro h
    exact ⟨h.1, above x h.1 h.2.1, fun y hy hty => h.2.2 y hy (by omega)⟩
  · intro h
    have hx := h.2.1
    exact ⟨h.1, by omega, fun y hy hty => h.2.2 y hy (above y hy hty)⟩

end RTDB.Read.Instant
