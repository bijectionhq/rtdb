import RTDB.Core.Subset
import RTDB.Reclaim.Collection

set_option autoImplicit false

/-!
The live page walk removes candidates, one key at a time. An unreadable
page ends the walk without releasing a candidate. For a fixed, distinct
directory of n candidates, the exact transferable state is n bits. Even
the single observation "would any candidate remain after this successful
continuation?" requires all of them.
-/

namespace RTDB.Reclaim.CatalogSweep

open RTDB.Core

variable {α : Type} [DecidableEq α]

def residual (names : List α) (seen : List (Option α)) : List α :=
  names.filter fun x => decide (none ∉ seen ∧ some x ∉ seen)

@[simp] theorem survives {names : List α} {seen : List (Option α)} {x : α} :
    x ∈ residual names seen ↔ x ∈ names ∧ none ∉ seen ∧ some x ∉ seen := by
  simp [residual]

theorem stable (names : List α) (seen : List (Option α)) :
    Encoding.Subset.stable names (residual names seen) :=
  Encoding.Subset.filtered _ _

omit [DecidableEq α] in
private theorem empty_iff {xs : List α} : xs = [] ↔ ∀ x, x ∉ xs := by
  constructor
  · rintro rfl x
    exact List.not_mem_nil
  · intro no
    cases xs with
    | nil => rfl
    | cons x rest => exact False.elim (no x (.head _))

theorem failed (names : List α) {seen : List (Option α)} (fault : none ∈ seen) :
    residual names seen = [] := by
  exact empty_iff.mpr fun _ mem => (survives.mp mem).2.1 fault

theorem append (names : List α) (before after : List (Option α)) :
    residual names (before ++ after) = residual (residual names before) after := by
  unfold residual
  rw [List.filter_filter]
  apply List.filter_congr
  intro x _
  apply Bool.eq_iff_iff.mpr
  simp [not_or, and_assoc, and_left_comm, and_comm]

theorem cost (names : List α) (before after : List (Option α)) :
    (residual names (before ++ after)).length ≤ (residual names before).length := by
  rw [append]
  exact List.length_filter_le _ _

theorem stopped (names : List α) (before after : List (Option α))
    (empty : residual names before = []) : residual names (before ++ after) = [] := by
  rw [append, empty]
  rfl

/-- All pages of the directory other than the desired survivors. -/
def visit (names keep : List α) : List α :=
  names.filter fun x => decide (x ∉ keep)

theorem reached {names keep : List α} (allowed : Encoding.Subset.stable names keep) :
    residual names ((visit names keep).map some) = keep := by
  apply Encoding.Subset.ext (stable _ _) allowed
  intro x mem
  simp [mem, visit]

/-- Restrict the continuation to successful reads and reveal only exhaustion. -/
def exhausted (names visits : List α) : Bool :=
  (residual names (visits.map some)).isEmpty

theorem probe {names current : List α} (allowed : Encoding.Subset.stable names current)
    (x : α) : exhausted current (visit names [x]) = true ↔ x ∉ current := by
  rw [exhausted, List.isEmpty_iff, empty_iff]
  constructor
  · intro empty mem
    apply empty x
    refine survives.mpr ⟨mem, ?_, ?_⟩
    · intro fault
      obtain ⟨_, _, eq⟩ := List.mem_map.mp fault
      contradiction
    · intro hit
      obtain ⟨y, kept, eq⟩ := List.mem_map.mp hit
      exact of_decide_eq_true (List.mem_filter.mp kept).2 (List.mem_singleton.mpr (Option.some.inj eq))
  · intro absent y mem
    obtain ⟨prior, _, missed⟩ := survives.mp mem
    have inside : y ∈ names := by
      rw [← allowed] at prior
      exact (List.mem_filter.mp prior).1
    have diff : y ≠ x := fun eq => absent (eq ▸ prior)
    exact missed (List.mem_map.mpr ⟨y, List.mem_filter.mpr ⟨inside, by simp [diff]⟩, rfl⟩)

theorem distinguish {names xs ys : List α} (left : Encoding.Subset.stable names xs)
    (right : Encoding.Subset.stable names ys) (eq : exhausted xs = exhausted ys) : xs = ys := by
  apply Encoding.Subset.ext left right
  intro x _
  have e : x ∉ xs ↔ x ∉ ys := by rw [← probe left, ← probe right, eq]
  by_cases a : x ∈ xs <;> by_cases b : x ∈ ys <;> simp [a, b] at e ⊢

theorem quotient (names : List α) (xs ys : List (Option α)) :
    exhausted (residual names xs) = exhausted (residual names ys) ↔
      residual names xs = residual names ys :=
  ⟨distinguish (stable _ _) (stable _ _), congrArg exhausted⟩

/-- Only histories are supplied to the encoder. The decoder sees the
code and an arbitrary later list of page visits. -/
theorem exact_codes {names : List α} (unique : names.Nodup) (width : Nat) :
    Encoding.Fits (fun _ => True) (fun seen => exhausted (residual names seen)) width ↔
      2 ^ names.length ≤ width := by
  rw [← (Encoding.Subset.subsets unique).exact exhausted
    (fun _ _ left right => distinguish left right)]
  constructor
  · rintro ⟨store, read, correct⟩
    refine ⟨fun chosen => store ((visit names chosen).map some), read, ?_⟩
    intro chosen allowed
    exact (correct _ trivial).trans (congrArg exhausted (reached allowed))
  · rintro ⟨store, read, correct⟩
    exact ⟨fun seen => store (residual names seen), read, fun seen _ => correct _ (stable _ _)⟩

theorem bit_capacity {names : List α} (unique : names.Nodup) (bits : Nat) :
    Encoding.Fits (fun _ => True) (fun seen => exhausted (residual names seen)) (2 ^ bits) ↔
      names.length ≤ bits := by
  rw [exact_codes unique]
  exact Encoding.bits_order _ _

/-- A complete walk can overprotect. Its roots and direct edges suffice
to keep every reachable object even without an exact enumeration. -/
theorem preserve {edges : EdgeRel} {roots stored : Names} {seen : List (Option Name)}
    (names : List Name) (healthy : Subset (Reach edges roots) stored)
    (start : ∀ x, roots x → some x ∈ seen)
    (step : ∀ x y, some x ∈ seen → edges x y → some y ∈ seen) :
    Subset (Reach edges roots) (fun x => stored x ∧ x ∉ residual names seen) := by
  intro x live
  have reached := closure_least (closed := fun x => some x ∈ seen) start step x live
  exact ⟨healthy _ live, fun mem => (survives.mp mem).2.2 reached⟩

/-- This is the graph-side eligibility projection. Physical deletion
must independently discharge the regional, seal and lease checks. -/
theorem collect_exact {edges : EdgeRel} {roots stored : Names} {seen : List (Option Name)}
    (names : List Name) (success : none ∉ seen)
    (start : ∀ x, roots x → some x ∈ seen)
    (step : ∀ x y, some x ∈ seen → edges x y → some y ∈ seen)
    (fromRoot : ∀ x, some x ∈ seen → Reach edges roots x) :
    Collection.collect edges roots stored (fun x => x ∈ names) =
      fun x => stored x ∧ x ∉ residual names seen := by
  funext x
  have reached : Reach edges roots x ↔ some x ∈ seen :=
    ⟨closure_least (closed := fun x => some x ∈ seen) start step x, fromRoot x⟩
  simp [Collection.collect, reached, success]

end RTDB.Reclaim.CatalogSweep
