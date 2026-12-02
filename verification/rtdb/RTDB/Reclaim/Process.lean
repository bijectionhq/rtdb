import RTDB.Reclaim.State

namespace RTDB.Reclaim

structure LocalRoot where
  cut : Position
  age : Nat
  closing : Bool
  inFlight : Nat
  deriving DecidableEq, Repr

structure Cover where
  first : Position
  exact : List Position
  deriving DecidableEq, Repr

def Cover.includes (cover : Cover) (cut : Position) : Prop :=
  cover.first ≤ cut ∨ cut ∈ cover.exact

structure RootTable where
  slots : List LocalRoot
  published : Cover
  pending : Option Cover

def RootTable.canAdmit (table : RootTable) (cut : Position) : Prop :=
  table.published.includes cut ∧ ∀ proposal, table.pending = some proposal → proposal.includes cut

def RootTable.valid (table : RootTable) : Prop :=
  ∀ root ∈ table.slots, table.canAdmit root.cut

theorem admit_sound {table : RootTable} {root : LocalRoot} (valid : table.valid)
    (admitted : table.canAdmit root.cut) :
    ({ table with slots := root :: table.slots } : RootTable).valid := by
  intro value mem
  simp only [List.mem_cons] at mem
  rcases mem with rfl | older
  · exact admitted
  · exact valid _ older

def youngCuts (table : RootTable) (tau : Nat) : List Position :=
  (table.slots.filter fun root => decide (root.age < tau ∧ table.published.first ≤ root.cut)).map (·.cut)

private theorem foldMin_le (first : Nat) (cuts : List Nat) :
    cuts.foldl min first ≤ first := by
  induction cuts generalizing first with
  | nil => exact Nat.le_refl first
  | cons cut rest ih =>
    rw [List.foldl_cons]
    exact Nat.le_trans (ih _) (Nat.min_le_left _ _)

private theorem foldMin_member (first : Nat) (cuts : List Nat) {cut : Nat} (member : cut ∈ cuts) :
    cuts.foldl min first ≤ cut := by
  induction cuts generalizing first with
  | nil => contradiction
  | cons lo rest ih =>
    simp only [List.mem_cons, List.foldl_cons] at member ⊢
    rcases member with rfl | tail
    · exact Nat.le_trans (foldMin_le _ _) (Nat.min_le_right _ _)
    · exact ih _ tail

def RootTable.propose (table : RootTable) (head : Position) (tau : Nat) : Cover :=
  let first := (youngCuts table tau).foldl min head
  let exactCuts := (table.slots.map (·.cut)).filter (fun cut => decide (cut < first))
  ⟨first, exactCuts⟩

theorem propose_sound {table : RootTable} {head : Position} {tau : Nat} {root : LocalRoot}
    (slots : root ∈ table.slots) (young : root.age < tau)
    (inRange : table.published.first ≤ root.cut) : (table.propose head tau).first ≤ root.cut := by
  apply foldMin_member
  apply List.mem_map.mpr
  refine ⟨root, List.mem_filter.mpr ⟨slots, ?_⟩, rfl⟩
  exact decide_eq_true ⟨young, inRange⟩

theorem proposal_covers_local {table : RootTable} {head : Position} {tau : Nat} {root : LocalRoot}
    (slots : root ∈ table.slots) : (table.propose head tau).includes root.cut := by
  by_cases inRange : (table.propose head tau).first ≤ root.cut
  · exact Or.inl inRange
  · apply Or.inr
    have exactCut := Nat.lt_of_not_ge inRange
    exact (List.mem_filter.mpr ⟨List.mem_map.mpr ⟨root, slots, rfl⟩, decide_eq_true exactCut⟩)

def acknowledge (table : RootTable) (proposal : Cover) (committed : Cover → Prop) : Prop :=
  table.pending = some proposal ∧ committed proposal

theorem adopt_sound {table : RootTable} {proposal : Cover} {committed : Cover → Prop}
    (valid : table.valid) (acked : acknowledge table proposal committed) :
    ({ table with published := proposal, pending := none } : RootTable).valid ∧ committed proposal := by
  refine ⟨?_, acked.2⟩
  intro root live
  exact ⟨(valid root live).2 proposal acked.1, by simp⟩

theorem discard_preserves_cover {table : RootTable} {committed : Cover → Prop}
    (valid : table.valid) (acked : committed table.published) :
    ({ table with pending := none } : RootTable).valid ∧ committed table.published := by
  refine ⟨?_, acked⟩
  intro root live
  exact ⟨(valid root live).1, by simp⟩

def dropLocal (root : LocalRoot) : Option LocalRoot :=
  if root.inFlight = 0 then none else some { root with closing := true }

theorem drop_local_waits_for_drain {root : LocalRoot}
    (removed : dropLocal root = none) : root.inFlight = 0 := by
  by_cases inflight : root.inFlight = 0
  · exact inflight
  · simp [dropLocal, inflight] at removed

theorem process_cover {edges : EdgeRel} {durable slots : Names}
    (covered : Subset slots (Reach edges durable)) (x : Name) :
    Reach edges (fun y => durable y ∨ slots y) x ↔ Reach edges durable x := by
  constructor
  · exact closure_least (edges := edges) (seed := fun y => durable y ∨ slots y)
      (closed := Reach edges durable) (fun y h => h.elim Reach.seed (covered y))
      (fun _ _ a b => .edge a b) x
  · exact closure_mono (fun _ _ h => h) (fun _ h => Or.inl h) _

end RTDB.Reclaim
