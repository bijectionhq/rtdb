import Init

set_option autoImplicit false

namespace RTDB.Reclaim.PageReach

variable {Page : Type}

structure Layout (Page : Type) where
  frontier : Nat
  reachable : Page → Prop

/-- A publication may leave the cursor alone or issue a whole interval.
Generations count from one. The frontier counts how many were issued. -/
structure Advances (generation : Page → Nat) (previous next : Layout Page) : Prop where
  ordered : previous.frontier ≤ next.frontier
  source : ∀ page, next.reachable page →
    previous.reachable page ∨
      previous.frontier < generation page ∧ generation page ≤ next.frontier

variable {generation : Page → Nat} {first middle last : Layout Page}

theorem Advances.refl (generation : Page → Nat) (layout : Layout Page) :
    Advances generation layout layout :=
  ⟨Nat.le_refl _, fun _ member => .inl member⟩

/-- Endpoints suffice for the guarantee across any number of publications.
No intermediate cursor or allocation log is needed. -/
theorem Advances.trans (left : Advances generation first middle)
    (right : Advances generation middle last) : Advances generation first last := by
  refine ⟨Nat.le_trans left.ordered right.ordered, ?_⟩
  intro page live
  rcases right.source page live with inherited | fresh
  · rcases left.source page inherited with shared | earlier
    · exact .inl shared
    · exact .inr ⟨earlier.1, Nat.le_trans earlier.2 right.ordered⟩
  · exact .inr ⟨Nat.lt_of_le_of_lt left.ordered fresh.1, fresh.2⟩

theorem older_page_is_shared (generation : Page → Nat) (old current : Layout Page)
    (history : Advances generation old current) (page : Page)
    (cutoff : generation page ≤ old.frontier) (reach : current.reachable page) :
    old.reachable page :=
  (history.source page reach).resolve_right fun fresh => Nat.not_lt_of_ge cutoff fresh.1

def collectible (generation : Page → Nat) (marked : Layout Page) (page : Page) : Prop :=
  generation page ≤ marked.frontier ∧ ¬marked.reachable page

theorem stale_mark_preserves_current (generation : Page → Nat) (marked current : Layout Page)
    (history : Advances generation marked current) (page : Page)
    (remove : collectible generation marked page) :
    ¬current.reachable page := by
  intro reach
  exact remove.2 (older_page_is_shared generation marked current history page remove.1 reach)

/-- For well-formed endpoints with a decidable mark, the interval rule
is necessary and sufficient for all stale removals to stay safe. -/
theorem advances_iff (ordered : first.frontier ≤ last.frontier)
    (issued : ∀ p, last.reachable p → generation p ≤ last.frontier)
    (mark : ∀ p, first.reachable p ∨ ¬first.reachable p) :
    Advances generation first last ↔
      ∀ p, collectible generation first p → ¬last.reachable p := by
  refine ⟨fun h => stale_mark_preserves_current generation first last h, ?_⟩
  intro safe
  refine ⟨ordered, ?_⟩
  intro p live
  rcases mark p with seen | missed
  · exact .inl seen
  · exact .inr ⟨Nat.lt_of_not_ge fun old => safe p ⟨old, missed⟩ live, issued p live⟩

theorem retained_references_survive_sweep (generation : Page → Nat)
    (marked current : Layout Page) (history : Advances generation marked current)
    (stored : Page → Prop) (complete : ∀ page, current.reachable page → stored page) :
    ∀ page, current.reachable page → stored page ∧ ¬collectible generation marked page := by
  intro page reach
  exact ⟨complete page reach, fun remove =>
    stale_mark_preserves_current generation marked current history page remove reach⟩

end RTDB.Reclaim.PageReach
