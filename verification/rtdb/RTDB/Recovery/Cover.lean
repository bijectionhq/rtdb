import Std

namespace RTDB.Recovery.Cover

structure Edges (D K : Type) where
  imageRoot : D
  through : Nat
  head : Nat
  keys : List K

def coverEdges (through head : Nat) (imageRoot : D) (keys : List K) : Option (Edges D K) :=
  if through ≤ head then some ⟨imageRoot, through, head, keys⟩ else none

def coversPosition (edges : Edges D K) (position : Nat) : Prop :=
  edges.through < position ∧ position ≤ edges.head

def firstPosition (through head : Nat) : Option Nat :=
  if through < head then some (through + 1) else none

theorem first_covered_position (edges : Edges D K) (first position : Nat)
    (known : firstPosition edges.through edges.head = some first) :
    coversPosition edges position ↔ first ≤ position ∧ position ≤ edges.head := by
  unfold firstPosition at known
  split at known
  · cases known
    simp [coversPosition, Nat.succ_le_iff]
  · contradiction

theorem cover_edges (through head position : Nat) (root : D) (keys : List K)
    (edges : Edges D K) (covers : coverEdges through head root keys = some edges) :
    edges.imageRoot = root ∧ edges.keys = keys ∧
      edges.through = through ∧ edges.head = head ∧
      (coversPosition edges position ↔ through < position ∧ position ≤ head) := by
  unfold coverEdges at covers
  split at covers
  · cases covers
    simp [coversPosition]
  · contradiction


structure AnnouncedBase (D K : Type) where
  position : Nat
  edges : Edges D K

def CoversRetained {D K : Type} (base : AnnouncedBase D K) (floor head : Nat) : Prop :=
  floor ≤ base.edges.through + 1 ∧ base.edges.through < base.position ∧
  base.position ≤ head ∧ base.edges.head = head

/-- The native reader subtracts one from a positive retained floor.
The ledger already records that predecessor. -/
def admitsCheckpoint (predecessor through : Nat) : Bool :=
  decide (predecessor ≤ through)

/-- Filter by the image cut before choosing the last publication in delivery order.
The selected announcement can still be in the future of a historical read. -/
def selected {D K : Type} (roots : List (AnnouncedBase D K)) (target : Nat) :=
  (roots.filter (fun b => decide (b.edges.through ≤ target))).getLast?

theorem selected_coverage {roots : List (AnnouncedBase D K)} {base : AnnouncedBase D K}
    {target : Nat} (predecessor : Nat) (choice : selected roots target = some base)
    (frames : ∀ b ∈ roots, b.edges.through < b.position)
    (same : base.edges.head = target) :
    base ∈ roots ∧ base.edges.through ≤ target ∧
      (CoversRetained base (predecessor + 1) target ↔
        admitsCheckpoint predecessor base.edges.through = true ∧ base.position ≤ target) := by
  unfold selected at choice
  obtain ⟨member, bound⟩ := List.mem_filter.mp (List.mem_of_getLast? choice)
  refine ⟨member, of_decide_eq_true bound, ?_⟩
  simp [CoversRetained, admitsCheckpoint, frames base member, same]

theorem delayed_publication :
    let b : AnnouncedBase Unit Unit := ⟨28, ⟨(), 24, 27, []⟩⟩
    let later := { b with edges := { b.edges with head := 28 } }
    selected [b] 27 = some b ∧ admitsCheckpoint 24 b.edges.through = true ∧
      ¬ CoversRetained b 25 27 ∧ admitsCheckpoint 25 b.edges.through = false ∧
      CoversRetained later 25 28 := by
  intro b later
  exact ⟨rfl, rfl, fun h => (by decide : ¬ 28 ≤ 27) h.2.2.1, rfl,
    Nat.le_refl _, (by decide : 24 < 28), Nat.le_refl _, rfl⟩

theorem always_recoverable
    (floor head : Nat) (liveRoots : List (AnnouncedBase D K))
    (readableImage : D → Prop) (readablePosition : Nat → Prop) (liveKey : K → Prop)
    (trimCoverage : floor = 1 ∨ ∃ base ∈ liveRoots, CoversRetained base floor head)
    (protectImage : ∀ base ∈ liveRoots, readableImage base.edges.imageRoot)
    (protectSuffix : ∀ base ∈ liveRoots, ∀ position,
      coversPosition base.edges position → readablePosition position)
    (protectKeys : ∀ base ∈ liveRoots, ∀ key ∈ base.edges.keys, liveKey key) :
    floor = 1 ∨ ∃ base ∈ liveRoots,
      CoversRetained base floor head ∧ readableImage base.edges.imageRoot ∧
      (∀ position, base.edges.through < position → position ≤ head → readablePosition position) ∧
      (∀ key ∈ base.edges.keys, liveKey key) := by
  rcases trimCoverage with genesis | ⟨base, member, retained⟩
  · exact Or.inl genesis
  · right
    refine ⟨base, member, retained, protectImage base member, ?_, protectKeys base member⟩
    intro position after before
    exact protectSuffix base member position ⟨after, by rwa [retained.2.2.2]⟩

end RTDB.Recovery.Cover
