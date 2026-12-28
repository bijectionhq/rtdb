set_option autoImplicit false

/-!
RTDB replays the authenticated entries in order.
A checkpoint can split the input only after every preceding decision succeeded.
The declarations keep the namespace of the log contract, which states its runs over them.
-/
namespace RTDB.Log.Contract

namespace Replay

universe u v w x

variable {S : Type u} {E : Type v} (accept : S → E → Prop) (step : S → E → S)

def guarded (s : S) : List E → Prop
  | [] => True
  | e :: es => accept s e ∧ guarded (step s e) es

theorem guarded_cons (s : S) (e : E) (es : List E) :
    guarded accept step s (e :: es) ↔ accept s e ∧ guarded accept step (step s e) es := by
  rw [guarded]

theorem guarded_append (s : S) (xs ys : List E) :
    guarded accept step s (xs ++ ys) ↔
      guarded accept step s xs ∧ guarded accept step (xs.foldl step s) ys := by
  induction xs generalizing s with
  | nil => simp [guarded]
  | cons e es ih => simp only [List.cons_append, guarded, List.foldl_cons, ih, and_assoc]

theorem guarded_mono {first second : S → E → Prop}
    (weaker : ∀ s e, first s e → second s e) (s : S) (es : List E)
    (legal : guarded first step s es) : guarded second step s es := by
  induction es generalizing s with
  | nil => exact True.intro
  | cons e es ih => exact ⟨weaker s e legal.1, ih _ legal.2⟩

theorem guarded_invariant (inv : S → Prop)
    (keep : ∀ s e, inv s → accept s e → inv (step s e)) (es : List E) (s : S)
    (start : inv s) (legal : guarded accept step s es) : inv (es.foldl step s) := by
  induction es generalizing s with
  | nil => exact start
  | cons e es ih => exact ih _ (keep s e start legal.1) legal.2

theorem invariant (inv : S → Prop) (keep : ∀ s e, inv s → inv (step s e))
    (es : List E) (s : S) (start : inv s) : inv (es.foldl step s) := by
  induction es generalizing s with
  | nil => exact start
  | cons e es ih => exact ih _ (keep s e start)

theorem project {T : Type w} {F : Type x} (next : T → F → T) (emit : E → List F) (view : S → T)
    (one : ∀ s e, view (step s e) = (emit e).foldl next (view s)) (s : S) (es : List E) :
    view (es.foldl step s) = (es.flatMap emit).foldl next (view s) := by
  induction es generalizing s with
  | nil => rfl
  | cons e es ih => rw [List.foldl_cons, ih, one, List.flatMap_cons, List.foldl_append]

variable [∀ s e, Decidable (accept s e)]

def guardStep (s : S) (e : E) : Option S :=
  if accept s e then some (step s e) else none

theorem replay_iff (s : S) (es : List E) (out : S) :
    es.foldlM (guardStep accept step) s = some out ↔
      guarded accept step s es ∧ es.foldl step s = out := by
  induction es generalizing s with
  | nil => simp [guarded]
  | cons e es ih =>
    by_cases ok : accept s e <;> simp [List.foldlM_cons, guardStep, guarded, ok, ih]

theorem guarded_iff_replay (s : S) (es : List E) :
    guarded accept step s es ↔ es.foldlM (guardStep accept step) s = some (es.foldl step s) := by
  simp [replay_iff]

end Replay

end RTDB.Log.Contract
