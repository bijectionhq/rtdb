import RTDB.System.Compose.AppliedAdvance

set_option autoImplicit false

namespace RTDB.System.Compose.OutputReservation

open RTDB.Reclaim hiding State

/-- Linearization of ObjectAllocator::reserve_file at the successful checked
advance. The last counter value is exhausted, never an issued sequence. -/
def file (producer : DatabaseId) (start : Nat) : Option (List ObjectKey × Nat) :=
  if start + 3 ≤ 2 ^ 64 - 1 then
    some ([⟨producer, start⟩, ⟨producer, start + 1⟩, ⟨producer, start + 2⟩], start + 3)
  else none

theorem file_range {p : DatabaseId} {start next : Nat} {keys : List ObjectKey}
    (issued : file p start = some (keys, next)) :
    keys.Nodup ∧ next = start + 3 ∧ next ≤ 2 ^ 64 - 1 ∧
    ∀ k ∈ keys, k.incarnation = p ∧ start ≤ k.seq ∧ k.seq < next := by
  unfold file at issued
  split at issued
  · rename_i room
    cases issued
    refine ⟨by simp [List.nodup_cons] <;> omega, rfl, room, ?_⟩
    intro k mem
    simp only [List.mem_cons, List.not_mem_nil, or_false] at mem
    rcases mem with rfl | rfl | rfl <;> exact ⟨rfl, by simp <;> omega, by simp <;> omega⟩
  · contradiction

/-- Flush uses two separate producer attempts. The in-cut duplicate check
is essential because both data files start at sequence zero. -/
theorem separate {p q : DatabaseId} {a b : List ObjectKey} {i j : Nat}
    (distinct : p ≠ q) (first : file p 0 = some (a, i)) (second : file q 0 = some (b, j)) :
    ∀ k ∈ a, k ∉ b := by
  intro k left right
  exact distinct (((file_range first).2.2.2 k left).1.symm.trans
    ((file_range second).2.2.2 k right).1)

def leaf (l : Ledger) (k : ObjectKey) : Ledger :=
  ⟨l.version + 1, { l.image with
    graph := { l.image.graph with decode := put (.obj k) (some []) l.image.graph.decode }
    born := fun x => l.image.born x ∨ x = .obj k
    allocations := put (.obj k) (some k.incarnation) l.image.allocations }⟩

/-- Installing an empty adjacency list can only narrow an unknown scope.
It never invalidates an already decoded recovery closure. -/
theorem keeps (l : Ledger) (k : ObjectKey) :
    l.image.recovery → (leaf l k).image.recovery := by
  rintro ⟨id, root, ckpt, live, owner, known⟩
  refine ⟨id, root, ckpt, live, owner, ?_⟩
  have edges : ∀ x, RTDB.Reclaim.Subset ((leaf l k).image.edges x) (l.image.edges x) := by
    have graph : ∀ x y, (leaf l k).image.graph.edges x y → l.image.graph.edges x y := by
      intro x y h
      by_cases eq : x = .obj k
      · simp [leaf, Graph.edges, eq] at h
      · simpa [leaf, Graph.edges, put, eq] using h
    intro x y h
    have narrow : (leaf l k).image.graph.edges x y ∨ l.image.supplied x y ∨ chain l.image.head x y →
        l.image.graph.edges x y ∨ l.image.supplied x y ∨ chain l.image.head x y :=
      fun e => e.elim (fun h => .inl (graph x y h)) Or.inr
    cases y <;> first | exact narrow h | exact ⟨h.1, narrow h.2⟩
  intro x reach
  rcases known x (closure_mono edges (fun _ h => h) x reach) with pos | cut | src | decoded
  · exact .inl pos
  · exact .inr (.inl cut)
  · exact .inr (.inr (.inl src))
  · refine .inr (.inr (.inr ?_))
    by_cases eq : x = .obj k <;> simp [leaf, put, eq, decoded]

theorem create {l : Ledger} {k : ObjectKey}
    (active : l.image.ended (.session k.incarnation) = none)
    (fresh : ¬ l.image.born (.obj k)) (free : l.image.graph.decode (.obj k) = none)
    (valid : (leaf l k).image.inv) :
    Ledger.Next (some l) (.update l.version none (.create k.incarnation (.obj k) []))
      (some (leaf l k)) := by
  refine .update (before := l) (apply_of_draft rfl ?_ valid (keeps l k))
  simp [draft, active, fresh, free, producer, leaf]

theorem collision {l : Ledger} {k : ObjectKey} (born : l.image.born (.obj k))
    (other : DatabaseId) (active : l.image.ended (.session other) = none) :
    RTDB.Reclaim.apply l.image none (.create other (.obj k) []) = .error .reused := by
  simp [RTDB.Reclaim.apply, Op.fenced, Op.writerOnly, draft, active, born]

def abandon (l : Ledger) (k : ObjectKey) : Ledger :=
  ⟨l.version + 1, { l.image with dropped := fun x => l.image.dropped x ∨ x = .obj k }⟩

/-- Explicit discharge after abandonment removes only this allocation seed.
A crash by itself leaves custody intact. Dropping never recycles a name. -/
theorem discharge {l : Ledger} (k : ObjectKey) (valid : l.image.inv) :
    Ledger.Next (some l) (.update l.version none (.dropAllocation (.obj k))) (some (abandon l k)) ∧
    (abandon l k).image.inv ∧ ¬ (abandon l k).image.inflight (.obj k) := by
  have sub : RTDB.Reclaim.Subset (abandon l k).image.reach l.image.reach := by
    refine closure_mono (fun _ _ h => h) ?_
    rintro x (head | flight | root)
    · exact .inl head
    · exact .inr (.inl ⟨flight.1, fun h => flight.2.1 (.inl h), flight.2.2⟩)
    · exact .inr (.inr root)
  have inv : (abandon l k).image.inv :=
    ⟨fun x h => valid.1 x (sub x h),
      fun p pos low h => valid.2.1 p pos low (sub _ h), valid.2.2⟩
  exact ⟨.update (before := l) (apply_of_draft rfl rfl inv (fun h => h)), inv,
    fun h => h.2.1 (.inr rfl)⟩

end RTDB.System.Compose.OutputReservation
