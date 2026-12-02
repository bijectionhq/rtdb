import Std

set_option autoImplicit false

namespace RTDB.System.Compose

structure Machine (State Action : Type) where
  initial : State → Prop
  next : State → Action → State → Prop

/-- Projections preserve the deployment's step numbers by stuttering. -/
structure Run {State Action : Type} (machine : Machine State Action) where
  state : Nat → State
  action : Nat → Action
  initial : machine.initial (state 0)
  next : ∀ time, machine.next (state time) (action time) (state (time + 1))

def Run.project {S A T B : Type} {source : Machine S A} {target : Machine T B}
    (run : Run source) (view : S → T) (label : S → A → B)
    (initial : ∀ s, source.initial s → target.initial (view s))
    (step : ∀ {s a t}, source.next s a t → target.next (view s) (label s a) (view t)) :
    Run target where
  state time := view (run.state time)
  action time := label (run.state time) (run.action time)
  initial := initial _ run.initial
  next time := step (run.next time)

theorem Run.invariant {S A : Type} {machine : Machine S A} (run : Run machine)
    (holds : S → Prop) (initial : ∀ s, machine.initial s → holds s)
    (preserved : ∀ {s a t}, holds s → machine.next s a t → holds t) (time : Nat) :
    holds (run.state time) := by
  induction time with
  | zero => exact initial _ run.initial
  | succ time ih => exact preserved ih (run.next time)

def update {Key Value : Type} [DecidableEq Key] (entries : Key → Value)
    (key : Key) (value : Value) : Key → Value :=
  fun k => if k = key then value else entries k

@[simp] theorem update_at {Key Value : Type} [DecidableEq Key] (entries : Key → Value)
    (key : Key) (value : Value) : update entries key value key = value := by simp [update]

@[simp] theorem update_elsewhere {Key Value : Type} [DecidableEq Key] (entries : Key → Value)
    {key other : Key} (different : other ≠ key) (value : Value) :
    update entries key value other = entries other := by simp [update, different]

theorem map_update {Key Value Mapped : Type} [DecidableEq Key] (entries : Key → Value)
    (key : Key) (value : Value) (f : Value → Mapped) :
    (fun k => f (update entries key value k)) = update (fun k => f (entries k)) key (f value) := by
  funext k
  by_cases same : k = key <;> simp [update, same]

@[simp] theorem update_current {Key Value : Type} [DecidableEq Key] (entries : Key → Value)
    (key : Key) : update entries key (entries key) = entries := by
  funext k
  by_cases same : k = key <;> simp [update, same]

end RTDB.System.Compose
