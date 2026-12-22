import RTDB.Reclaim.CatalogWalk

set_option autoImplicit false

/-!
Which deltas can a catalog publish while a stale mark from a previous
root is outstanding? Only local child names are subject to this cursor.
Top keys, inherited pages and other dependencies can still mediate paths.
The names in the graph distinguish complete storage keys.
-/

namespace RTDB.Reclaim.CatalogAllocation

open CatalogWalk PageReach

def capacity : Nat := 2 ^ 62

def page (space : Incarnation) (i : Nat) : Name := .obj ⟨space, 2 ^ 63 + i⟩

theorem page_injective {a b : Incarnation} {i j : Nat} :
    page a i = page b j ↔ a = b ∧ i = j := by
  constructor
  · intro same
    obtain ⟨owner, seq⟩ := fresh_name_injective same
    exact ⟨owner, Nat.add_left_cancel seq⟩
  · rintro ⟨rfl, rfl⟩
    rfl

structure Image where
  roots : List Name
  edges : EdgeRel
  count : Nat

def Image.live (s : Image) : Names := Reach s.edges (seeds s.roots)

def Image.layout (s : Image) (space : Incarnation) : Layout Nat where
  frontier := s.count
  reachable i := i < capacity ∧ s.live (page space i)

def Image.Valid (s : Image) (space : Incarnation) : Prop :=
  s.count ≤ capacity ∧ ∀ i, (s.layout space).reachable i → i < s.count

/-- Only references between two surviving versions of an immutable
page are relevant. Pages outside either closure are unconstrained. -/
def Frozen (start finish : Image) : Prop :=
  ∀ p, start.live p → finish.live p → ∀ q, finish.edges p q → start.edges p q

/-- Check each new root and the outgoing references of each supplied
directory against either the prior mark or the supplied set. -/
structure Patch (space : Incarnation) (start finish : Image) (added : Names) : Prop where
  roots : ∀ p ∈ finish.roots, start.live p ∨ added p
  links : ∀ p, added p → ∀ q, finish.edges p q → start.live q ∨ added q
  fresh : ∀ i, i < capacity → added (page space i) → start.count ≤ i ∧ i < finish.count

variable {start finish : Image} {space : Incarnation} {added : Names}
  {reader : Reader} {fuel : Nat} {seen : List Name}

/-- The patch need only check the supplied directory edges. The older
closure follows through every shared page without a rescan. -/
theorem Patch.covers (patch : Patch space start finish added) (same : Frozen start finish)
    {p : Name} (live : finish.live p) : start.live p ∨ added p := by
  induction live with
  | seed root => exact patch.roots _ root
  | edge before link ih =>
    rcases ih with old | new
    · exact .inl (.edge old (same _ old before _ link))
    · exact patch.links _ new _ link

def changed (start finish : Image) : Names := fun p => finish.live p ∧ ¬ start.live p

theorem Patch.required (patch : Patch space start finish added) (same : Frozen start finish) :
    Subset (changed start finish) added :=
  fun _ h => (patch.covers same h.1).resolve_left h.2

theorem Patch.advances (patch : Patch space start finish added) (same : Frozen start finish)
    (ordered : start.count ≤ finish.count) :
    Advances Nat.succ (start.layout space) (finish.layout space) := by
  refine ⟨ordered, ?_⟩
  rintro i ⟨bound, live⟩
  rcases patch.covers same live with old | written
  · exact .inl ⟨bound, old⟩
  · obtain ⟨lo, hi⟩ := patch.fresh i bound written
    exact .inr ⟨Nat.succ_le_succ lo, hi⟩

/-- Sweep any candidate list at the old image. Even a failed walk must be safe.
Only the marked namespace and the ordinals below its cursor are covered. -/
def Safe (space : Incarnation) (start finish : Image) (reader : Reader) (fuel : Nat) : Prop :=
  ∀ i, i < start.count → ∀ names, page space i ∈ sweep reader fuel start.roots names →
    ¬finish.live (page space i)

theorem safe (ok : Local reader start.edges) (bound : start.count ≤ capacity)
    (next : Advances Nat.succ (start.layout space) (finish.layout space)) (n : Nat) :
    Safe space start finish reader n := by
  intro i past names remove live
  have old := older_page_is_shared _ _ _ next i past ⟨Nat.lt_of_lt_of_le past bound, live⟩
  exact protects ok n names old.2 remove

theorem Patch.safe (patch : Patch space start finish added) (same : Frozen start finish)
    (ordered : start.count ≤ finish.count) (ok : Local reader start.edges)
    (bound : start.count ≤ capacity) (n : Nat) : Safe space start finish reader n :=
  CatalogAllocation.safe ok bound (patch.advances same ordered) n

private theorem mark (ok : Local reader start.edges)
    (done : trace reader fuel start.roots = some seen) (p : Name) :
    start.live p ∨ ¬start.live p := by
  by_cases mem : p ∈ seen
  · exact .inl ((coverage ok done p).mp mem)
  · exact .inr fun live => mem ((coverage ok done p).mpr live)

/-- A completed walk supplies decidability of the mark. A single unseen
slot is enough to witness an unsafe publication. -/
theorem safe_iff (ok : Local reader start.edges)
    (done : trace reader fuel start.roots = some seen)
    (ordered : start.count ≤ finish.count) (valid : finish.Valid space) :
    Safe space start finish reader fuel ↔
      Advances Nat.succ (start.layout space) (finish.layout space) := by
  refine ⟨?_, fun next => safe ok (Nat.le_trans ordered valid.1) next fuel⟩
  intro guarded
  have decided : ∀ i, (start.layout space).reachable i ∨ ¬(start.layout space).reachable i := by
    intro i
    by_cases small : i < capacity
    · rcases mark ok done (page space i) with live | missed
      · exact .inl ⟨small, live⟩
      · exact .inr fun h => missed h.2
    · exact .inr fun h => small h.1
  refine (advances_iff ordered valid.2 decided).mpr ?_
  rintro i ⟨past, missed⟩ ⟨bound, live⟩
  have absent : page space i ∉ seen := fun h => missed ⟨bound, (coverage ok done _).mp h⟩
  apply guarded i past [page space i] _ live
  rw [streamed, done]
  simp [absent]

/-- Every safe publication admits the least patch, the exact difference
of the closures. This direction needs a complete old traversal. -/
theorem least_patch (ok : Local reader start.edges)
    (done : trace reader fuel start.roots = some seen)
    (ordered : start.count ≤ finish.count) (valid : finish.Valid space)
    (guarded : Safe space start finish reader fuel) :
    Patch space start finish (changed start finish) := by
  have next := (safe_iff ok done ordered valid).mp guarded
  have split : ∀ p, finish.live p → start.live p ∨ changed start finish p := by
    intro p live
    rcases mark ok done p with old | missed
    · exact .inl old
    · exact .inr ⟨live, missed⟩
  refine ⟨fun p root => split p (.seed root), fun _ h q e => split q (.edge h.1 e), ?_⟩
  rintro i bound ⟨live, missed⟩
  rcases next.source i ⟨bound, live⟩ with old | written
  · exact False.elim (missed old.2)
  · exact ⟨Nat.le_of_succ_le_succ written.1, written.2⟩

theorem patch_iff (ok : Local reader start.edges)
    (done : trace reader fuel start.roots = some seen)
    (ordered : start.count ≤ finish.count) (valid : finish.Valid space)
    (same : Frozen start finish) :
    (∃ additions, Patch space start finish additions) ↔ Safe space start finish reader fuel := by
  constructor
  · rintro ⟨_, patch⟩
    exact patch.safe same ordered ok (Nat.le_trans ordered valid.1) fuel
  · intro guarded
    exact ⟨_, least_patch ok done ordered valid guarded⟩

/-- Materialize the least patch from two successful traversals. Repetitions
on a shared path do not change the required set of names. -/
def additions (prior current : List Name) : List Name :=
  current.filter fun p => decide (p ∉ prior)

theorem exact_additions (ok : Local reader start.edges)
    (done : trace reader fuel start.roots = some seen)
    {nextReader : Reader} {fuel' : Nat} {visited : List Name}
    (ok' : Local nextReader finish.edges)
    (next : trace nextReader fuel' finish.roots = some visited) (p : Name) :
    p ∈ additions seen visited ↔ changed start finish p := by
  simp [additions, changed, Image.live, coverage ok done, coverage ok' next]

/-- Reusing an old page need not change its contents or either cursor.
Admitting one new root suffices to make a stale removal unsafe. -/
theorem reuse (space : Incarnation) (i : Nat) (room : i < capacity) :
    ∃ (before after : Image) (scan : Reader),
      before.count = i + 1 ∧ before.count = after.count ∧
      before.Valid space ∧ after.Valid space ∧ Frozen before after ∧
      Local scan before.edges ∧ trace scan 0 before.roots = some [] ∧
      ¬Safe space before after scan 0 := by
  let root : Name := .pos 1
  let leaf := page space i
  let links : EdgeRel := fun p q => p = root ∧ q = leaf
  let scan : Reader := fun p => some (if p = root then [leaf] else [])
  let before : Image := ⟨[], links, i + 1⟩
  let after : Image := ⟨[root], links, i + 1⟩
  have narrow : ∀ s : Image, s.edges = links → (∀ p ∈ s.roots, p = root) →
      ∀ p, s.live p → p = root ∨ p = leaf := by
    intro s eq seeds' p live
    induction live with
    | seed member => exact .inl (seeds' _ member)
    | edge _ link _ =>
      rw [eq] at link
      exact .inr link.2
  have valid (s : Image) (eq : s.edges = links) (seeds' : ∀ p ∈ s.roots, p = root)
      (count : s.count = i + 1) : s.Valid space := by
    refine ⟨count.symm ▸ room, ?_⟩
    rintro j ⟨_, live⟩
    rcases narrow s eq seeds' _ live with impossible | same
    · simp [root, page] at impossible
    · exact (page_injective.mp same).2 ▸ count.symm ▸ Nat.lt_succ_self _
  refine ⟨before, after, scan, rfl, rfl,
    valid before rfl (by simp [before]) rfl, valid after rfl (by simp [after]) rfl,
    fun _ _ _ _ h => h, ?_, rfl, ?_⟩
  · intro p todo read q
    simp [scan] at read
    rw [← read]
    by_cases h : p = root <;> simp [h, before, links]
  · intro no
    apply no i (Nat.lt_succ_self i) [leaf] (by simp [before, sweep, leaf])
    exact .edge (x := root) (.seed List.mem_cons_self) ⟨rfl, rfl⟩

/-! A reader can forget names, ordinal numbers and all prior replies.
Ask only if the next k unit reservations all succeed, through a fixed
future horizon. Saturation is the exact residual for this language. -/

open RTDB.Core.Encoding

def allAccepted (limit used : Nat) : Nat → Bool
  | 0 => true
  | k + 1 => if used < limit then allAccepted limit (used + 1) k else false

theorem batch (limit used k : Nat) (valid : used ≤ limit) :
    allAccepted limit used k = decide (used + k ≤ limit) := by
  induction k generalizing used with
  | zero => simp [allAccepted, valid]
  | succ k ih =>
    rw [allAccepted]
    split
    · rename_i room
      rw [ih _ room]
      congr 2
      omega
    · simp [show ¬used + (k + 1) ≤ limit by omega]

def observe (limit horizon used : Nat) (k : Fin (horizon + 1)) : Bool :=
  allAccepted limit used k.val

def remaining (limit horizon used : Nat) := min horizon (limit - used)

private def answers (horizon room : Nat) (k : Fin (horizon + 1)) := decide (k.val ≤ room)

private theorem project (limit horizon used : Nat) (valid : used ≤ limit) :
    observe limit horizon used = answers horizon (remaining limit horizon used) := by
  funext k
  unfold observe answers remaining
  rw [batch _ _ _ valid]
  apply Bool.eq_iff_iff.mpr
  simp only [decide_eq_true_eq]
  constructor
  · intro admits
    exact Nat.le_min.mpr ⟨Nat.le_of_lt_succ k.isLt, by omega⟩
  · intro fits
    have right := Nat.le_trans fits (Nat.min_le_right _ _)
    omega

private theorem separate {horizon x y : Nat} (hx : x ≤ horizon) (hy : y ≤ horizon)
    (same : answers horizon x = answers horizon y) : x = y := by
  have a := congrFun same ⟨x, Nat.lt_succ_of_le hx⟩
  have b := congrFun same ⟨y, Nat.lt_succ_of_le hy⟩
  simp [answers] at a b
  omega

theorem quotient (limit horizon x y : Nat) (hx : x ≤ limit) (hy : y ≤ limit) :
    observe limit horizon x = observe limit horizon y ↔
      remaining limit horizon x = remaining limit horizon y := by
  rw [project _ _ _ hx, project _ _ _ hy]
  exact ⟨separate (Nat.min_le_left _ _) (Nat.min_le_left _ _), congrArg (answers horizon)⟩

private def counts (n : Nat) : Ranking (fun i => i ≤ n) (n + 1) where
  rank := id
  decode := id
  positive := Nat.succ_pos _
  packed _ h := ⟨Nat.lt_succ_of_le h, rfl⟩
  unpacked _ h := ⟨Nat.le_of_lt_succ h, rfl⟩

/-- A partial observation of the allocator can restrict the cursor to
an interval. For a finite query horizon, every count near exhaustion
remains visible and all counts with at least that much room coincide. -/
theorem interval_codes {X : Type} {legal : X → Prop} (used : X → Nat)
    {lo hi limit : Nat} (ordered : lo ≤ hi) (valid : hi ≤ limit)
    (interval : ∀ n, (∃ x, legal x ∧ used x = n) ↔ lo ≤ n ∧ n ≤ hi)
    (horizon width : Nat) :
    Fits legal (fun x => observe limit horizon (used x)) width ↔
      remaining limit horizon lo - remaining limit horizon hi + 1 ≤ width := by
  let room := remaining limit horizon
  let rank := fun x => room (used x) - room hi
  let read := fun n => answers horizon (room hi + n)
  have range (x : X) (h : legal x) : lo ≤ used x ∧ used x ≤ hi :=
    (interval _).mp ⟨x, h, rfl⟩
  have monotone {a b : Nat} (h : a ≤ b) : room b ≤ room a :=
    Nat.le_min.mpr ⟨Nat.min_le_left _ _, Nat.le_trans (Nat.min_le_right _ _) (Nat.sub_le_sub_left h _)⟩
  have projected (x : X) (h : legal x) :
      observe limit horizon (used x) = read (rank x) := by
    have right := (range x h).2
    rw [project _ _ _ (Nat.le_trans right valid)]
    unfold read rank
    rw [Nat.add_sub_of_le (monotone right)]
  have reduced : Fits legal (fun x => observe limit horizon (used x)) width ↔
      Fits legal (fun x => read (rank x)) width := by
    constructor
    · rintro ⟨store, decode, ok⟩
      exact ⟨store, decode, fun x h => (ok x h).trans (projected x h)⟩
    · rintro ⟨store, decode, ok⟩
      exact ⟨store, decode, fun x h => (ok x h).trans (projected x h).symm⟩
  rw [reduced]
  refine (counts (room lo - room hi)).image_iff rank read ?_ ?_ ?_
  · intro x h
    exact Nat.sub_le_sub_right (monotone (range x h).1) _
  · intro i bound
    let n := min hi (limit - (room hi + i))
    have extent : lo ≤ n ∧ n ≤ hi := by
      simp only [n, room, remaining] at bound ⊢
      constructor <;> omega
    obtain ⟨x, h, exact'⟩ := (interval n).mpr extent
    refine ⟨x, h, ?_⟩
    unfold rank
    rw [exact']
    simp only [n, room, remaining] at bound ⊢
    omega
  · intro i j left right same
    have small (k : Nat) (bound : k ≤ room lo - room hi) : room hi + k ≤ horizon := by
      have orderedRoom := monotone ordered
      have maxRoom : room lo ≤ horizon := Nat.min_le_left _ _
      omega
    exact Nat.add_left_cancel (separate (small i left) (small j right) same)

theorem exact_codes (limit horizon width : Nat) :
    Fits (fun used => used ≤ limit) (observe limit horizon) width ↔
      min horizon limit + 1 ≤ width := by
  simpa [remaining] using interval_codes (legal := fun used => used ≤ limit) id
    (Nat.zero_le limit) (Nat.le_refl limit) (fun n => by simp) horizon width

/-- There are 2^62 + 1 legal counters, including exhaustion. Even the
unit-issue observations alone require a 63rd bit across this domain. -/
theorem counter_bits (bits : Nat) :
    Fits (fun used => used ≤ capacity) (observe capacity capacity) (2 ^ bits) ↔
      63 ≤ bits := by
  rw [exact_codes, Nat.min_self]
  unfold capacity
  constructor
  · intro needed
    apply Nat.le_of_not_gt
    intro small
    have := (bits_order bits 62).mpr (Nat.le_of_lt_succ small)
    omega
  · intro enough
    have := (bits_order 63 bits).mpr enough
    omega

end RTDB.Reclaim.CatalogAllocation
