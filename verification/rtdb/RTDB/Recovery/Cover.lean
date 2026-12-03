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
