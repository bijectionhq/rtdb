import RTDB.System.Multi.RecoveredImage

set_option autoImplicit false

namespace RTDB.System.Multi.RecoveredImage.NonemptySuffix

open RTDB.Core.Resolve

variable {B V A : Type}

/-- Regrouping decoded records preserves both folds, including material rejection.
This does not make an interior ordinal a publishable packet endpoint. -/
theorem replay_flat (src : Source B V A) (base : Material × Directory A)
    (xs : List (Chunk V A)) :
    replay src base [xs.flatten] = replay src base xs := by
  simp only [replay, events, List.flatten_cons, List.flatten_nil, List.append_nil,
    List.foldl_cons, List.foldl_nil, advance, applyChunk, List.foldl_flatten]

private theorem failed (src : Source B V A) (xs : List (Chunk V A)) :
    xs.foldl (advance src) none = none := by
  have step (chunk : Chunk V A) : advance src none chunk = none := by
    unfold advance applyChunk
    induction chunk with
    | nil => rfl
    | cons _ _ ih => exact ih
  induction xs with
  | nil => rfl
  | cons x xs ih => rw [List.foldl_cons, step, ih]

theorem replay_append (src : Source B V A) (base : Material × Directory A)
    (xs ys : List (Chunk V A)) :
    replay src base (xs ++ ys) = (replay src base xs).bind (fun mid => replay src mid ys) := by
  have split : events (xs ++ ys) = events xs ++ events ys := by
    simp only [events, List.flatten_append, List.map_append]
  unfold replay
  rw [split, List.foldl_append, List.foldl_append]
  cases xs.foldl (advance src) (some base.1) with
  | none => rw [failed]; rfl
  | some _ => rfl

/-- Preserve occurrence order and transaction boundaries, even for an empty arm. -/
def arms (items : Chunk V A) : List (Retained.Tx A × List (Core.Op V)) :=
  items.filterMap fun
    | .tx tx ops => some (tx, ops)
    | .control .. => none

theorem arms_split (left right : Chunk V A) (tx : Retained.Tx A) (ops : List (Core.Op V)) :
    arms (left ++ .tx tx ops :: right) = arms left ++ (tx, ops) :: arms right := by
  unfold arms
  rw [List.filterMap_append]
  rfl

end RTDB.System.Multi.RecoveredImage.NonemptySuffix
