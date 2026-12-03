import RTDB.Reclaim.PageReach
import RTDB.Reclaim.Name

namespace RTDB.Reclaim

abbrev EdgeRel := Name → Names

structure Graph where
  decode : Name → Option (List Edge)
  scope : EdgeRel

def Graph.edges (graph : Graph) : EdgeRel := fun x y =>
  match graph.decode x with
  | some edges => ∃ e ∈ edges, e.child = y
  | none => graph.scope x y

inductive Reach (edges : EdgeRel) (seed : Names) : Names where
  | seed {x} : seed x → Reach edges seed x
  | edge {x y} : Reach edges seed x → edges x y → Reach edges seed y

theorem closure_mono {left right : EdgeRel} {a b : Names}
    (edges : ∀ x, Subset (left x) (right x)) (seeds : Subset a b) :
    Subset (Reach left a) (Reach right b) := by
  intro x member
  induction member with
  | seed h => exact .seed (seeds _ h)
  | edge _ h ih => exact .edge ih (edges _ _ h)

theorem closure_least {edges : EdgeRel} {seed closed : Names}
    (contains : Subset seed closed) (step : ∀ x y, closed x → edges x y → closed y) :
    Subset (Reach edges seed) closed := by
  intro x member
  induction member with
  | seed h => exact contains _ h
  | edge _ h ih => exact step _ _ ih h

theorem reach_union {I : Type} (edges : EdgeRel) (seeds : I → Names) (x : Name) :
    Reach edges (fun y => ∃ i, seeds i y) x ↔ ∃ i, Reach edges (seeds i) x := by
  constructor
  · intro h
    induction h with
    | seed h =>
      obtain ⟨i, member⟩ := h
      exact ⟨i, .seed member⟩
    | edge _ step ih =>
      obtain ⟨i, member⟩ := ih
      exact ⟨i, .edge member step⟩
  · rintro ⟨i, member⟩
    exact closure_mono (fun _ _ h => h) (fun _ h => ⟨i, h⟩) _ member

theorem release_frees_exactly (edges : EdgeRel) (own remaining : Names) (x : Name) :
    (Reach edges (fun y => own y ∨ remaining y) x ∧ ¬ Reach edges remaining x) ↔
      (Reach edges own x ∧ ¬ Reach edges remaining x) := by
  constructor
  · rintro ⟨h, notRemaining⟩
    have split : ∀ {y}, Reach edges (fun z => own z ∨ remaining z) y →
        Reach edges own y ∨ Reach edges remaining y := by
      intro y member
      induction member with
      | seed s => exact s.elim (fun h => Or.inl (.seed h)) (fun h => Or.inr (.seed h))
      | edge _ next ih => exact ih.elim (fun h => Or.inl (.edge h next)) (fun h => Or.inr (.edge h next))
    exact ⟨(split h).resolve_right notRemaining, notRemaining⟩
  · rintro ⟨ownReach, notRemaining⟩
    exact ⟨closure_mono (fun _ _ h => h) (fun _ h => Or.inl h) _ ownReach, notRemaining⟩

theorem overapprox_safe {real upper : EdgeRel} {seed : Names}
    (covers : ∀ x, Subset (real x) (upper x)) {x : Name}
    (outside : ¬ Reach upper seed x) : ¬ Reach real seed x :=
  fun member => outside (closure_mono covers (fun _ h => h) _ member)

def chain (head : Position) : EdgeRel := fun x y =>
  ∃ n, x = .pos n ∧ y = .pos (n + 1) ∧ n < head

theorem chain_closure {head first : Position} (valid : first ≤ head) (x : Name) :
    Reach (chain head) (fun n => n = .pos first) x ↔
      ∃ n, x = .pos n ∧ first ≤ n ∧ n ≤ head := by
  constructor
  · intro h
    induction h with
    | seed s => exact ⟨first, s, Nat.le_refl _, valid⟩
    | edge _ e ih =>
      obtain ⟨n, src, dest, beforeHead⟩ := e
      obtain ⟨p, eq, lo, _⟩ := ih
      rw [src] at eq
      cases eq
      exact ⟨n + 1, dest, Nat.le_trans lo (Nat.le_succ n), Nat.succ_le_of_lt beforeHead⟩
  · rintro ⟨n, rfl, lo, hi⟩
    induction n with
    | zero =>
      have : first = 0 := Nat.eq_zero_of_le_zero lo
      exact .seed (by rw [this])
    | succ n ih =>
      by_cases same : first = n + 1
      · exact .seed (by rw [same])
      · have before : first < n + 1 := Nat.lt_of_le_of_ne lo same
        have member := ih (Nat.le_of_lt_succ before) (Nat.le_trans (Nat.le_succ n) hi)
        exact .edge member ⟨n, rfl, rfl, Nat.lt_of_succ_le hi⟩

theorem stale_page_mark_preserves_reach {before after : PageReach.Layout Name}
    {beforeEdges afterEdges : EdgeRel} {beforeRoots afterRoots : Names} (generation : Name → Nat)
    (history : PageReach.AdvancesFrom generation before after)
    (marked : ∀ page, before.reachable page ↔ Reach beforeEdges beforeRoots page)
    (installed : ∀ page, after.reachable page ↔ Reach afterEdges afterRoots page)
    {page : Name} (old : generation page ≤ before.frontier)
    (unmarked : ¬ Reach beforeEdges beforeRoots page) : ¬ Reach afterEdges afterRoots page := by
  have removable : PageReach.collectible generation before page :=
    ⟨old, fun observed => unmarked ((marked page).mp observed)⟩
  intro reachable
  exact PageReach.stale_mark_preserves_current generation before after history page removable
    ((installed page).mpr reachable)

end RTDB.Reclaim
