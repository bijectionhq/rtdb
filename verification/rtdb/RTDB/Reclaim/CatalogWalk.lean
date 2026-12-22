import RTDB.Reclaim.CatalogSweep

set_option autoImplicit false

/-!
Run the catalog sweep on a stack. The only correspondence required of
the reader is local to one successful page expansion. Child order is
stack order and can differ from publication order. A task represents a
visit, including repeated occurrences of a shared child.
-/

namespace RTDB.Reclaim.CatalogWalk

open CatalogSweep

abbrev Reader := Name → Option (List Name)

/-- Reading a task can fail. A successful expansion supplies precisely
the direct references of the page, next task first. -/
def Local (reader : Reader) (edges : EdgeRel) : Prop :=
  ∀ page todo, reader page = some todo → ∀ x, x ∈ todo ↔ edges page x

/-- A graph with an unreadable page may protect its entire scope.
The worklist gives up on every candidate in this case. -/
def decoded (g : Graph) : Reader := fun p => (g.decode p).map (List.map Edge.child)

theorem local_decoded (g : Graph) : Local (decoded g) g.edges := by
  intro page todo read x
  cases h : g.decode page with
  | none => simp [decoded, h] at read
  | some children =>
    simp [decoded, h] at read
    rw [← read, List.mem_map, Graph.edges, h]

def seeds (todo : List Name) : Names := fun x => x ∈ todo

/-- The reference trace needs no visited set. Overrun and I/O failure
share the same refusal to issue candidates. -/
def trace (reader : Reader) : Nat → List Name → Option (List Name)
  | _, [] => some []
  | 0, _ :: _ => none
  | n + 1, page :: todo => match reader page with
    | none => none
    | some children => (trace reader n (children ++ todo)).map (page :: ·)

/-- Candidate subtraction may finish before the reader, without
materializing the trace. -/
def sweep (reader : Reader) : Nat → List Name → List Name → List Name
  | _, _, [] => []
  | _, [], names => names
  | 0, _ :: _, _ => []
  | n + 1, page :: todo, name :: names => match reader page with
    | none => []
    | some children => sweep reader n (children ++ todo) (residual (name :: names) [some page])

theorem streamed (reader : Reader) (n : Nat) (todo names : List Name) :
    sweep reader n todo names = match trace reader n todo with
      | none => []
      | some seen => residual names (seen.map some) := by
  have all_true (xs : List Name) : xs.filter (fun _ => true) = xs :=
    List.filter_eq_self.mpr fun _ _ => rfl
  induction n generalizing todo names with
  | zero =>
    cases names <;> cases todo <;> simp [sweep, trace, residual, all_true]
  | succ n ih =>
    cases names with
    | nil =>
      rw [sweep]
      cases trace reader (n+1) todo <;> rfl
    | cons a names =>
      cases todo with
      | nil => simp [sweep, trace, residual, all_true]
      | cons page todo =>
        rw [sweep, trace]
        cases reader page with
        | none => rfl
        | some children =>
          dsimp
          rw [ih]
          cases trace reader n (children ++ todo) with
          | none => rfl
          | some seen => exact (CatalogSweep.append _ [some page] (seen.map some)).symm

variable {reader : Reader} {edges : EdgeRel} {n : Nat} {todo seen : List Name}

theorem expand (ok : Local reader edges) {page : Name} {children : List Name}
    (read : reader page = some children) (todo : List Name) (x : Name) :
    Reach edges (seeds (page :: todo)) x ↔
      x = page ∨ Reach edges (seeds (children ++ todo)) x := by
  constructor
  · intro live
    induction live with
    | seed mem =>
      rcases List.mem_cons.mp mem with eq | tail
      · exact .inl eq
      · exact .inr (.seed (List.mem_append.mpr (.inr tail)))
    | edge _ step ih =>
      right
      rcases ih with rfl | earlier
      · exact .seed (List.mem_append.mpr (.inl ((ok _ _ read _).mpr step)))
      · exact .edge earlier step
  · rintro (rfl | live)
    · exact .seed (.head _)
    · induction live with
      | seed mem =>
        rcases List.mem_append.mp mem with child | tail
        · exact .edge (.seed (.head _)) ((ok _ _ read _).mp child)
        · exact .seed (.tail _ tail)
      | edge _ step ih => exact .edge ih step

private theorem empty {edges : EdgeRel} (x : Name) : ¬ Reach edges (seeds []) x :=
  closure_least (closed := fun _ => False) (fun _ => List.not_mem_nil)
    (fun _ _ impossible _ => impossible) x

private theorem steps {P : Nat → List Name → List Name → Prop}
    (done : trace reader n todo = some seen) (nil : ∀ k, P k [] [])
    (cons : ∀ k page todo children rest, reader page = some children →
      trace reader k (children ++ todo) = some rest → P k (children ++ todo) rest →
      P (k+1) (page :: todo) (page :: rest)) : P n todo seen := by
  induction n generalizing todo seen with
  | zero =>
    cases todo with
    | nil =>
      simp [trace] at done
      exact done.symm ▸ nil 0
    | cons => contradiction
  | succ n ih =>
    cases todo with
    | nil =>
      simp [trace] at done
      exact done.symm ▸ nil (n+1)
    | cons page todo =>
      rw [trace] at done
      cases h : reader page with
      | none => simp [h] at done
      | some children =>
        cases t : trace reader n (children ++ todo) with
        | none => simp [h, t] at done
        | some rest =>
          simp [h, t] at done
          rw [← done]
          exact cons _ _ _ _ _ h t (ih t)

theorem coverage (ok : Local reader edges) (done : trace reader n todo = some seen) (x : Name) :
    x ∈ seen ↔ Reach edges (seeds todo) x := by
  refine steps (P := fun _ start visits => x ∈ visits ↔ Reach edges (seeds start) x) done
    (fun _ => by simp [empty]) ?_
  intro _ page tail children rest read _ ih
  rw [List.mem_cons, ih, expand ok read]

theorem protects (ok : Local reader edges) (n : Nat) (names : List Name)
    {x : Name} (live : Reach edges (seeds todo) x) : x ∉ sweep reader n todo names := by
  rw [streamed]
  cases h : trace reader n todo with
  | none => exact List.not_mem_nil
  | some visits =>
    intro mem
    exact (survives.mp mem).2.2 (List.mem_map.mpr ⟨x, (coverage ok h x).mpr live, rfl⟩)

theorem collect (ok : Local reader edges) (done : trace reader n todo = some seen)
    (stored : Names) (names : List Name) :
    Collection.collect edges (seeds todo) stored (fun x => x ∈ names) =
      fun x => stored x ∧ x ∉ sweep reader n todo names := by
  have reached : ∀ x, some x ∈ seen.map some ↔ Reach edges (seeds todo) x := by
    intro x
    simpa using coverage ok done x
  rw [streamed, done]
  exact collect_exact names (by simp) (fun x hx => (reached x).mpr (.seed hx))
    (fun x y hx hxy => (reached y).mpr (.edge ((reached x).mp hx) hxy))
    (fun x => (reached x).mp)

/-- Every budget at least the trace length returns the identical trace.
Every smaller budget fails, even on repeated page names. -/
theorem budget (done : trace reader n todo = some seen) :
    ∀ k, trace reader k todo = if seen.length ≤ k then some seen else none := by
  refine steps (P := fun _ start visits => ∀ k, trace reader k start =
      if visits.length ≤ k then some visits else none) done (fun k m => by simp [trace]) ?_
  intro _ page tail children rest read _ ih k
  cases k with
  | zero => simp [trace]
  | succ k =>
    rw [trace, read]
    dsimp
    rw [ih]
    by_cases enough : rest.length ≤ k <;> simp [enough]

/-- Completing one stack then resuming beneath it spends exactly the
number of visits in its trace. -/
theorem resume (done : trace reader n todo = some seen) :
    ∀ k more, trace reader (seen.length + k) (todo ++ more) =
      (trace reader k more).map (seen ++ ·) := by
  refine steps (P := fun _ start visits => ∀ k more,
    trace reader (visits.length + k) (start ++ more) =
    (trace reader k more).map (visits ++ ·)) done ?_ ?_
  · intro _ k more
    simp
  · intro _ page tail children rest read _ ih k more
    rw [List.length_cons, Nat.succ_add, List.cons_append, trace, read]
    dsimp
    rw [← List.append_assoc, ih]
    cases trace reader k more <;> rfl

/-- Only reachable pages have to be readable. An ordinal decreases on
each direct dependency. No bound on unrelated pages is required. -/
def Ranked (reader : Reader) (edges : EdgeRel) (roots : List Name) (rank : Name → Nat) : Prop :=
  ∀ page, Reach edges (seeds roots) page →
    ∃ children, reader page = some children ∧ ∀ child ∈ children, rank child < rank page

/-- A completed walk supplies its own ranking. The final occurrence of
a child is strictly later than the final occurrence of its parent. -/
def distance : List Name → Name → Nat
  | [], _ => 0
  | _ :: rest, page => if page ∈ rest then distance rest page else rest.length

private theorem earlier (x : Name) (visits : List Name) (mem : x ∈ visits) :
    distance visits x < visits.length := by
  induction visits with
  | nil => contradiction
  | cons _ rest ih =>
    rw [distance, List.length_cons]
    split
    · exact Nat.lt_succ_of_lt (ih ‹x ∈ rest›)
    · exact Nat.lt_succ_self _

private theorem later {x : Name} (page : Name) (mem : x ∈ seen) :
    distance (page :: seen) x = distance seen x := by
  rw [distance, ite_eq_left mem]

theorem ranked (ok : Local reader edges) (done : trace reader n todo = some seen) :
    Ranked reader edges todo (distance seen) := by
  unfold Ranked
  simp only [← coverage ok done]
  refine steps (P := fun _ _ visits => ∀ page ∈ visits,
    ∃ children, reader page = some children ∧
    ∀ child ∈ children, distance visits child < distance visits page) done ?_ ?_
  · simp
  intro _ page tail children rest read continued ih x mem
  by_cases again : x ∈ rest
  · obtain ⟨next, hx, smaller⟩ := ih x again
    refine ⟨next, hx, ?_⟩
    intro child member
    have occurs : child ∈ rest :=
      (coverage ok continued _).mpr (.edge ((coverage ok continued _).mp again)
        ((ok _ _ hx _).mp member))
    rw [later _ occurs, later _ again]
    exact smaller _ member
  · have eq := (List.mem_cons.mp mem).resolve_right again
    subst x
    refine ⟨children, read, ?_⟩
    intro child member
    have occurs : child ∈ rest :=
      (coverage ok continued _).mpr (.seed (List.mem_append.mpr (.inl member)))
    rw [later _ occurs]
    rw [distance, ite_eq_right again]
    exact earlier child _ occurs

/-- Expand to a given depth and count task occurrences, independently
of traversal fuel. Shared subtrees contribute once for each incoming
slot and roots are themselves tasks. -/
def visits (reader : Reader) : Nat → List Name → Nat
  | 0, _ => 0
  | height + 1, todo =>
    (todo.map fun p => 1 + visits reader height ((reader p).getD [])).sum

private theorem visits_cons (height : Nat) (page : Name) (tail children : List Name)
    (read : reader page = some children) :
    visits reader (height+1) (page :: tail) =
      (visits reader height children + visits reader (height+1) tail) + 1 := by
  rw [visits, visits, List.map_cons, read, List.sum_cons]
  dsimp
  omega

variable {rank : Name → Nat} {roots : List Name} {height : Nat}

private theorem finite (ok : Local reader edges) (ordered : Ranked reader edges roots rank)
    (small : ∀ p ∈ todo, Reach edges (seeds roots) p ∧ rank p < height) :
    ∃ seen, trace reader (visits reader height todo) todo = some seen ∧
      seen.length = visits reader height todo := by
  induction height generalizing todo with
  | zero =>
    cases todo with
    | nil => exact ⟨[], rfl, rfl⟩
    | cons p _ => exact False.elim (Nat.not_lt_zero _ (small p (.head _)).2)
  | succ height subtrees =>
    induction todo with
    | nil => exact ⟨[], rfl, rfl⟩
    | cons p todo siblings =>
      obtain ⟨live, bound⟩ := small p (.head _)
      obtain ⟨children, read, lower⟩ := ordered p live
      obtain ⟨first, childWalk, childCost⟩ := subtrees (todo := children) fun x member =>
        ⟨.edge live ((ok _ _ read _).mp member),
          Nat.lt_of_lt_of_le (lower x member) (Nat.le_of_lt_succ bound)⟩
      obtain ⟨rest, tailWalk, tailCost⟩ := siblings fun x member => small x (.tail _ member)
      rw [visits_cons height p todo children read]
      refine ⟨p :: (first ++ rest), ?_, ?_⟩
      · rw [trace, read]
        dsimp
        rw [← childCost, resume childWalk, tailWalk]
        rfl
      · rw [List.length_cons, List.length_append, childCost, tailCost]

/-- The arithmetic visit count is both necessary and sufficient for
this worklist, at any valid height bound on the roots. -/
theorem exact_work (ok : Local reader edges) (ordered : Ranked reader edges roots rank)
    (bound : ∀ p ∈ roots, rank p < height) (k : Nat) :
    (trace reader k roots).isSome = true ↔ visits reader height roots ≤ k := by
  obtain ⟨seen, done, cost⟩ := finite ok ordered (todo := roots) fun p member =>
    ⟨.seed member, bound p member⟩
  rw [budget done, cost]
  split <;> simp_all only [Option.isSome_some, Option.isSome_none, Bool.false_eq_true]

private theorem root_bound (rank : Name → Nat) (p : Name) (member : p ∈ roots) :
    rank p < (roots.map rank).sum + 1 := by
  induction roots with
  | nil => contradiction
  | cons x tail ih =>
    rw [List.map_cons, List.sum_cons]
    rcases List.mem_cons.mp member with rfl | rest
    · omega
    · have h := ih rest
      omega

/-- A natural ranking is necessary as well as sufficient. Readable
cycles cannot be completed by choosing a larger visit limit. -/
theorem completes (ok : Local reader edges) (roots : List Name) :
    (∃ n seen, trace reader n roots = some seen) ↔ ∃ rank, Ranked reader edges roots rank := by
  constructor
  · rintro ⟨_, seen, done⟩
    exact ⟨distance seen, ranked ok done⟩
  · rintro ⟨rank, ordered⟩
    obtain ⟨seen, done, _⟩ := finite ok ordered (todo := roots) fun p member =>
      ⟨.seed member, root_bound rank p member⟩
    exact ⟨_, seen, done⟩

/-- No visit limit can make a cyclic or unreadable live graph release
a page. A private unreadable page off the graph is irrelevant. -/
theorem blocked (ok : Local reader edges) (missing : ∀ rank, ¬Ranked reader edges roots rank)
    (k : Nat) (names : List Name) : sweep reader k roots names = [] := by
  rw [streamed]
  cases h : trace reader k roots with
  | none => rfl
  | some seen => exact False.elim (missing _ (ranked ok h))

/-- The survivor criterion uses local edges, a decreasing rank, a
budget and the initial candidates. No coverage premise or completed
trace is needed. -/
theorem survivors (ok : Local reader edges) (ordered : Ranked reader edges roots rank)
    (bound : ∀ p ∈ roots, rank p < height) (k : Nat) (names : List Name) (x : Name) :
    x ∈ sweep reader k roots names ↔
      visits reader height roots ≤ k ∧ x ∈ names ∧ ¬Reach edges (seeds roots) x := by
  rw [streamed, ← exact_work ok ordered bound]
  cases done : trace reader k roots with
  | none => simp
  | some seen => simp [coverage ok done]

end RTDB.Reclaim.CatalogWalk
