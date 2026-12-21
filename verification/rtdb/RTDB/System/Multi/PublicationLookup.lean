import Std

set_option autoImplicit false
namespace RTDB.System.Multi.PublicationLookup

/-! RootRegister.decode validates unique positions. The key is the
position and catalog together. The optional digest names the whole object.
Pending and first-split entries never enter the covered vector. -/

variable {K D : Type} [DecidableEq K]

/-- Former sealed_object scan, including fall-through on log coverage. -/
def scan (key : K) : List (K × Option D) → Option D
  | [] => none
  | (k, some d) :: xs => if k = key then some d else scan key xs
  | (_, none) :: xs => scan key xs

theorem absent (key : K) (xs : List (K × Option D)) (h : key ∉ xs.map Prod.fst) :
    scan key xs = none := by
  induction xs with
  | nil => rfl
  | cons row xs ih =>
    obtain ⟨k, digest⟩ := row
    have ne : k ≠ key := fun eq => h (List.mem_cons.mpr (.inl eq.symm))
    have tail : key ∉ xs.map Prod.fst := fun mem => h (List.mem_cons_of_mem _ mem)
    cases digest <;> simp [scan, ne, ih tail]

theorem attached (xs : List (K × Option D)) (unique : (xs.map Prod.fst).Nodup)
    (row : K × Option D) (mem : row ∈ xs) : scan row.1 xs = row.2 := by
  induction xs with
  | nil => cases mem
  | cons head xs ih =>
    obtain ⟨k, digest⟩ := head
    simp only [List.map_cons, List.nodup_cons] at unique
    rcases List.mem_cons.mp mem with rfl | tail
    · cases digest <;> simp [scan, absent k xs unique.1]
    · have ne : k ≠ row.1 := fun eq => unique.1 (List.mem_map.mpr ⟨row, tail, eq.symm⟩)
      cases digest <;> simp [scan, ne, ih unique.2 tail]

/-- Any visited prefix of the descending ordering, including a stop on
error or first segment match. Each old lookup supplies exactly the digest
carried by the borrowed row. Thus selectors see the same inputs in order. -/
theorem selectors (xs visited : List (K × Option D)) (unique : (xs.map Prod.fst).Nodup)
    (subset : ∀ row ∈ visited, row ∈ xs) :
    visited.map (fun row => (row.1, scan row.1 xs)) = visited := by
  induction visited with
  | nil => rfl
  | cons row rest ih =>
    rw [List.map_cons, attached xs unique row (subset row (by simp)),
      ih (fun r h => subset r (List.mem_cons_of_mem _ h))] <;> rfl

/-- Without validation a later seal could overrule an unsealed entry. -/
theorem duplicate (k : K) (d : D) : scan k [(k, none), (k, some d)] ≠ none := by
  simp [scan]

end RTDB.System.Multi.PublicationLookup
