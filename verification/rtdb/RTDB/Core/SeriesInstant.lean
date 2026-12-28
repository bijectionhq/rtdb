import Logkeeper.Contract
import Logkeeper.Catalog

set_option autoImplicit false

namespace RTDB.Transaction.SeriesInstant

variable {α : Type}

/-- One projected series. A sample retains its value, label, expiry and units as one payload. -/
inductive Op (α : Type) where
  | put (t : Int) (row : α)
  | point (t : Int)
  | span (lo : Int) (hi : Option Int)

structure Commit (α : Type) where
  version : Nat
  edits : List (Op α)

def covers (t : Int) : Op α → Bool
  | .put at_ _ | .point at_ => decide (t = at_)
  | .span lo none => decide (lo ≤ t)
  | .span lo (some hi) => decide (lo ≤ t ∧ t < hi)

def applyOp (t : Int) (old : Option α) (op : Op α) : Option α :=
  if covers t op then
    match op with
    | .put _ row => some row
    | _ => none
  else old

/-- At one instant, the union of masks and the surviving staged append. -/
def reduce (t : Int) (ops : List (Op α)) : Bool × Option α :=
  (ops.any (covers t), ops.foldl (applyOp t) none)

def overlay (old : Option α) (r : Bool × Option α) : Option α :=
  r.2.or (if r.1 then none else old)

def step (t : Int) (old : Option α) (c : Commit α) : Option α :=
  overlay old (reduce t c.edits)

def history (t : Int) : Logkeeper.Fold.Fold (Commit α) (Option α → Option α) :=
  Logkeeper.Fold.machine (step t)

def live (t : Int) (v : Logkeeper.Catalog.CutView.View) (s : List (Commit α)) : Option (Option α) :=
  (Logkeeper.Catalog.CutView.read (history t) Commit.version v s).map (fun run => run none)

theorem live_at_cut (t : Int) (v : Logkeeper.Catalog.CutView.View) (s : List (Commit α))
    (hf : v.floor ≤ v.cut) (hh : v.cut ≤ v.head) :
    live t v s = some (((history t).readCut Commit.version v.cut s) none) := by
  unfold live
  simp only [Logkeeper.Catalog.CutView.read_admitted _ _ _ _ hf hh, Option.map_some]

theorem reduction_exact (t : Int) (old : Option α) (ops : List (Op α)) :
    overlay old (reduce t ops) = ops.foldl (applyOp t) old := by
  have action : ∀ (xs : List (Op α)) (base : Option α),
      xs.foldl (applyOp t) base =
        if xs.any (covers t) then xs.foldl (applyOp t) none else base := by
    intro xs
    induction xs with
    | nil => intro base; rfl
    | cons x xs ih =>
      intro base
      cases h : covers t x with
      | true =>
        have hit : applyOp t base x = applyOp t none x := by simp [applyOp, h]
        simp [h, hit]
      | false =>
        simp only [List.foldl_cons, List.any_cons, h, Bool.false_or]
        have skip (a : Option α) : applyOp t a x = a := by simp [applyOp, h]
        rw [skip, skip]
        exact ih base
  simp only [overlay, reduce]
  by_cases mask : ops.any (covers t) = true
  · simp only [mask, ite_true]
    have hit := action ops old
    simp only [mask, ite_true] at hit
    rw [hit]
    cases ops.foldl (applyOp t) none <;> rfl
  · simp only [mask]
    have miss := action ops old
    have empty := action ops none
    simp only [mask] at miss empty
    rw [miss, empty]
    rfl

/-- Any covering staged operation cuts the committed input, even if its
last image is withheld or a later staged removal leaves a vacancy. -/
theorem masked_base (t : Int) (ops : List (Op α)) (a b : Option α)
    (hit : ops.any (covers t) = true) :
    ops.foldl (applyOp t) a = ops.foldl (applyOp t) b := by
  rw [← reduction_exact, ← reduction_exact]
  simp [overlay, reduce, hit]

/-- At a projected vacancy no span can produce a transient winner. -/
theorem span_preserves_absence (t lo : Int) (hi : Option Int) :
    applyOp t (none : Option α) (.span lo hi) = none := by
  simp [applyOp]

theorem staged_at_cut (t : Int) (v : Logkeeper.Catalog.CutView.View) (s : List (Commit α))
    (hf : v.floor ≤ v.cut) (hh : v.cut ≤ v.head) (ops : List (Op α)) :
    (live t v s).map (fun old => overlay old (reduce t ops)) =
      some (ops.foldl (applyOp t) (((history t).readCut Commit.version v.cut s) none)) := by
  rw [live_at_cut t v s hf hh]
  exact congrArg some (reduction_exact t _ ops)

theorem checkpoint (t : Int) (old : Option α) (initial suffix : List (Commit α)) :
    (history t).run (initial ++ suffix) old = (history t).run suffix ((history t).run initial old) :=
  Logkeeper.Fold.machine_checkpoint (step t) old initial suffix

/-- One decision is projected onto both stores. A refusal keeps both predecessors. -/
def publish {β : Type} (t : Int) (old : β × Option α) (decision : Option (β × Commit α)) : β × Option α :=
  match decision with
  | none => old
  | some (rows, c) => (rows, step t old.2 c)

theorem mixed_commit {β : Type} (t : Int) (old : β × Option α) (rows : β) (c : Commit α) :
    publish t old (some (rows, c)) = (rows, c.edits.foldl (applyOp t) old.2) := by
  simp [publish, step, reduction_exact]

theorem rollback {β : Type} (t : Int) (old : β × Option α) : publish t old none = old := rfl

namespace Controls

theorem order_matters :
    overlay (some 0) (reduce 4 [.point 4, .put 4 (1 : Nat)]) ≠
      overlay (some 0) (reduce 4 [.put 4 (1 : Nat), .point 4]) := by decide

theorem exclusive_end :
    overlay (some (7 : Nat)) (reduce 4 [.span 1 (some 4)]) = some 7 := by decide

end Controls
end RTDB.Transaction.SeriesInstant
