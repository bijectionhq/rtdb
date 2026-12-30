import RTDB.Log.Served

/-!
The mutex in rust/crates/served/src/served.rs serializes Revocations::{open, keep,
settle_owed} through the last persist, including tail_end waits.
Project the journal onto one tail and observe it at guard release.
A live slot exposes the ledger for the next decision, while none hides the
possibly stale ledger from mutators (synchronous readers can still see it).
The history is the writer's prefix, not a claim about a newer writer's tip.
Recovery supplies the validated replay after the generation check.
ServedTurn.tla expands the waits and the take before append for a finite journal.
-/
set_option autoImplicit false

namespace RTDB.Log.Served.Turn

inductive Settlement where
  | kept (through : Nat)
  | revoked (frontier : Nat)

def record : Settlement → Event
  | .kept n => .kept n
  | .revoked n => .revoked n

/-- A settlement pass can stop after any committed prefix.
An interrupted persist may itself have landed, even without a reply.
An empty projection includes a write to another tail. -/
inductive Move : List Event → Option Tail → List Event → Option Tail → Prop where
  | unchanged (h s) : Move h s h s
  | recover (h fresh) :
      Move h none fresh (some (servedRun fresh Tail.init))
  | keep (h t p) :
      Move h (some t) (h ++ [.claim p]) (some (step t (.claim p)))
  | settle (h t) (done : List Settlement) :
      Move h (some t) (h ++ done.map record) (some (servedRun (done.map record) t))
  | cutClaim (h t) (landed : Option Nat) :
      Move h (some t) (h ++ landed.toList.map Event.claim) none
  | cutSettlement (h t) (landed : List Settlement) :
      Move h (some t) (h ++ landed.map record) none

/-- Without progress, only a successful replay can enable either mutator. -/
theorem replay_before_reuse {h fresh : List Event} {t : Tail}
    (m : Move h none fresh (some t)) : t = servedRun fresh Tail.init := by
  cases m
  rfl

/-- A turn starting with progress cannot interleave a claim with a
settlement, even if its final append is interrupted. -/
theorem serialized {h fresh : List Event} {t : Tail} {s : Option Tail}
    (m : Move h (some t) fresh s) :
    (∃ p, fresh = h ++ [Event.claim p]) ∨
    (∃ rows : List Settlement, fresh = h ++ rows.map record) := by
  cases m with
  | unchanged => exact Or.inr ⟨[], by simp⟩
  | keep => exact Or.inl ⟨_, rfl⟩
  | settle | cutSettlement => exact Or.inr ⟨_, rfl⟩
  | cutClaim =>
    rename_i landed
    cases landed with
    | none => exact Or.inr ⟨[], rfl⟩
    | some p => exact Or.inl ⟨p, rfl⟩

inductive Run : List Event → Option Tail → Prop where
  | start : Run [] none
  | next {h s h' s'} : Run h s → Move h s h' s' → Run h' s'

def coherent (h : List Event) : Option Tail → Prop
  | none => True
  | some t => t = servedRun h Tail.init

theorem replay_agrees {h : List Event} {s : Option Tail} (r : Run h s) :
    coherent h s := by
  induction r with
  | start => exact True.intro
  | next _ m ih =>
    cases m with
    | unchanged => exact ih
    | recover => rfl
    | cutClaim | cutSettlement => exact True.intro
    | keep =>
      simp only [coherent, servedRun] at ih ⊢
      rw [ih, List.foldl_append]
      rfl
    | settle =>
      simp only [coherent, servedRun] at ih ⊢
      rw [ih, List.foldl_append]

theorem live_feed {h : List Event} {t : Tail} (r : Run h (some t)) :
    t.w.incidents = (if t.revoked then [0] else []) := by
  have eq : t = servedRun h Tail.init := replay_agrees r
  rw [eq]
  exact served_run_once h

end RTDB.Log.Served.Turn
