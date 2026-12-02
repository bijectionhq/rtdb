import RTDB.Core.Fold

namespace RTDB.Core.Control

structure Binding where
  incarnation : Incarnation
  log : String
  deriving DecidableEq, Repr

inductive Slot where
  | vacant
  | active (binding : Binding)
  | detached (incarnation : Incarnation)
  deriving DecidableEq, Repr

structure Catalog where
  slot : String → Slot
  used : Incarnation → Bool

def empty : Catalog := ⟨fun _ => .vacant, fun _ => false⟩

def resolve (c : Catalog) (name : String) : Option Binding :=
  match c.slot name with
  | .active b => some b
  | _ => none

def attach (c : Catalog) (name : String) (binding : Binding) : Catalog :=
  if (resolve c name).isNone ∧ c.used binding.incarnation = false then
    ⟨fun n => if n = name then .active binding else c.slot n,
     fun i => if i = binding.incarnation then true else c.used i⟩
  else c

def detach (c : Catalog) (name : String) : Catalog :=
  match resolve c name with
  | none => c
  | some b => { c with slot := fun n => if n = name then .detached b.incarnation else c.slot n }

def applyOp (c : Catalog) : Op V → Catalog
  | .attach name incarnation log => attach c name ⟨incarnation, log⟩
  | .detach name => detach c name
  | _ => c

def machine (V : Type) : Machine Catalog (Batch V) :=
  ⟨empty, fun c b => b.ops.foldl applyOp c⟩

theorem attach_unique (c : Catalog) (name : String) (current candidate : Binding)
    (active : resolve c name = some current) : attach c name candidate = c := by
  simp [attach, active]

theorem attach_does_not_reuse (c : Catalog) (name : String) (b : Binding)
    (used : c.used b.incarnation = true) : attach c name b = c := by
  simp [attach, used]

theorem detach_marks_terminal (c : Catalog) (name : String) (b : Binding)
    (active : resolve c name = some b) :
    (detach c name).slot name = .detached b.incarnation ∧ resolve (detach c name) name = none := by
  unfold detach
  rw [active]
  simp [resolve]

def Terminal (c : Catalog) (name : String) (incarnation : Incarnation) : Prop :=
  c.used incarnation = true ∧ ∀ b, resolve c name = some b → b.incarnation ≠ incarnation

theorem preserves_terminal (op : Op V) (terminal : Terminal c name incarnation) :
    Terminal (applyOp c op) name incarnation := by
  have used := terminal.1
  cases op with
  | attach other candidate log =>
    change Terminal (attach c other ⟨candidate, log⟩) name incarnation
    by_cases sameInc : candidate = incarnation
    · subst candidate
      rw [attach_does_not_reuse c other ⟨incarnation, log⟩ used]
      exact terminal
    · by_cases accepts : (resolve c other).isNone ∧ c.used candidate = false
      · rw [attach, ite_eq_left accepts]
        by_cases sameName : name = other
        · subst other
          refine ⟨by simp [Ne.symm sameInc, used], ?_⟩
          intro b found
          have eq : (⟨candidate, log⟩ : Binding) = b := by simpa [resolve] using found
          simpa [← eq] using sameInc
        · simpa [Terminal, resolve, sameName, Ne.symm sameInc] using terminal
      · rw [attach, ite_eq_right accepts]
        exact terminal
  | detach other =>
    change Terminal (detach c other) name incarnation
    unfold detach
    cases active : resolve c other with
    | none => exact terminal
    | some b =>
      by_cases same : name = other
      · subst other
        exact ⟨used, by simp [resolve]⟩
      · simpa [Terminal, resolve, same] using terminal
  | _ => exact terminal

def AllocationsKnown (c : Catalog) : Prop :=
  ∀ name b, resolve c name = some b → c.used b.incarnation = true

theorem step_tracks_allocations (c : Catalog) (op : Op V) (known : AllocationsKnown c) :
    AllocationsKnown (applyOp c op) := by
  cases op with
  | attach name candidate log =>
    change AllocationsKnown (attach c name ⟨candidate, log⟩)
    by_cases accepts : (resolve c name).isNone ∧ c.used candidate = false
    · rw [attach, ite_eq_left accepts]
      intro other b active
      by_cases sameName : other = name
      · subst other
        have eq : (⟨candidate, log⟩ : Binding) = b := by simpa [resolve] using active
        rw [← eq]
        simp
      · have used := known other b (by simpa [resolve, sameName] using active)
        simp [used]
    · rw [attach, ite_eq_right accepts]
      exact known
  | detach name =>
    change AllocationsKnown (detach c name)
    unfold detach
    cases active : resolve c name with
    | none => exact known
    | some binding =>
      intro other b found
      by_cases sameName : other = name
      · subst other
        simp [resolve] at found
      · exact known other b (by simpa [resolve, sameName] using found)
  | _ => exact known

theorem op_fold_tracks_allocations (c : Catalog) (ops : List (Op V)) (known : AllocationsKnown c) :
    AllocationsKnown (ops.foldl applyOp c) := by
  induction ops generalizing c with
  | nil => exact known
  | cons op ops ih => exact ih _ (step_tracks_allocations c op known)

theorem catalog_tracks_allocations (h : List (Entry V)) : AllocationsKnown (fold (machine V) h) := by
  suffices general : ∀ c, AllocationsKnown c → AllocationsKnown (h.foldl (applyEntry (machine V)) c) from
    general empty (by simp [AllocationsKnown, resolve, empty])
  induction h with
  | nil => intro c known; exact known
  | cons e h ih =>
    intro c known
    cases e with
    | batch b => exact ih _ (op_fold_tracks_allocations c b.ops known)
    | _ => exact ih c known

theorem detach_terminal (c : Catalog) (name : String) (b : Binding) (ops : List (Op V))
    (active : resolve c name = some b) (known : AllocationsKnown c) :
    Terminal (ops.foldl applyOp (detach c name)) name b.incarnation := by
  have terminated : Terminal (detach c name) name b.incarnation := by
    exact ⟨by simpa only [detach, active] using known name b active,
      by simp [(detach_marks_terminal c name b active).2]⟩
  generalize detach c name = start at terminated ⊢
  induction ops generalizing start with
  | nil => exact terminated
  | cons op ops ih => exact ih _ (preserves_terminal op terminated)

end RTDB.Core.Control
