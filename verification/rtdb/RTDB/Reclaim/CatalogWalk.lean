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

theorem coverage (ok : Local reader edges) (done : trace reader n todo = some seen) (x : Name) :
    x ∈ seen ↔ Reach edges (seeds todo) x := by
  induction n generalizing todo seen with
  | zero =>
    cases todo with
    | nil =>
      simp [trace] at done
      simp [done, empty]
    | cons => contradiction
  | succ n ih =>
    cases todo with
    | nil =>
      simp [trace] at done
      simp [done, empty]
    | cons page todo =>
      rw [trace] at done
      cases h : reader page with
      | none => simp [h] at done
      | some children =>
        cases t : trace reader n (children ++ todo) with
        | none => simp [h, t] at done
        | some rest =>
          simp [h, t] at done
          rw [← done, List.mem_cons, ih t, expand ok h]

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

end RTDB.Reclaim.CatalogWalk
