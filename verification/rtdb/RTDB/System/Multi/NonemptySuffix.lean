import RTDB.System.Multi.RecoveredImage
import RTDB.System.Multi.ReceiptReplay
import RTDB.System.Multi.RecoveredRetry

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

/-- Logical versions, including every control. The caller separately authenticates
the stream basis and the physical packet endpoints. -/
def spans (after through : Nat) : Chunk V A → Bool
  | [] => after == through
  | item :: rest => item.version == after + 1 && spans (after + 1) through rest

theorem spans_append (after through : Nat) (xs ys : Chunk V A) :
    spans after through (xs ++ ys) =
      (spans after (after + xs.length) xs && spans (after + xs.length) through ys) := by
  induction xs generalizing after with
  | nil => simp [spans]
  | cons x xs ih =>
    have next : after + (xs.length + 1) = after + 1 + xs.length := by omega
    simp only [List.cons_append, List.length_cons, spans, ih (after + 1), next, Bool.and_assoc]

/-- At the decoded boundary, guard the directory even for empty applications.
No calls to the historical producer, and no reconstruction of erased bodies. -/
def install (src : Source B V A) (base : Material × Directory A)
    (after through : Nat) (items : Chunk V A) : Option (Material × Directory A) :=
  if spans after through items then
    ((events [items]).foldlM (Logkeeper.Fold.guardStep Directory.permits Directory.step)
      base.2).bind fun _ => replay src base [items]
  else none

variable {src : Source B V A} {base out : Material × Directory A}
  {after through : Nat} {items : Chunk V A}

theorem install_iff :
    install src base after through items = some out ↔
      spans after through items = true ∧
      Logkeeper.Fold.guarded Directory.permits Directory.step base.2 (events [items]) ∧
      replay src base [items] = some out := by
  unfold install
  constructor
  · intro ran
    split at ran
    · rename_i interval
      cases h : (events [items]).foldlM
          (Logkeeper.Fold.guardStep Directory.permits Directory.step) base.2 with
      | none => rw [h] at ran; contradiction
      | some d =>
        rw [h] at ran
        exact ⟨interval, ((Logkeeper.Catalog.Factors.run_iff _ _ _ _ _).mp h).1, ran⟩
    · contradiction
  · rintro ⟨interval, legal, ran⟩
    rw [interval, if_pos rfl, (Logkeeper.Fold.guarded_iff_machineM _ _ _ _).mp legal]
    exact ran

private theorem directory_result (ran : replay src base [items] = some out) :
    out.2 = (events [items]).foldl Directory.step base.2 := by
  unfold replay at ran
  cases h : [items].foldl (advance src) (some base.1) with
  | none => rw [h] at ran; contradiction
  | some m => rw [h, Option.map_some] at ran; cases ran; rfl

/-- Both directions use the actual intermediate material and directory.
The split can be empty on either side. -/
theorem install_append (xs ys : Chunk V A) :
    install src base after through (xs ++ ys) = some out ↔
      ∃ mid, install src base after (after + xs.length) xs = some mid ∧
        install src mid (after + xs.length) through ys = some out := by
  have split : events [xs ++ ys] = events [xs] ++ events [ys] := by
    simp only [events, List.flatten_cons, List.flatten_nil, List.append_nil, List.map_append,
      List.flatten_append]
  have join : replay src base [xs ++ ys] =
      (replay src base [xs]).bind (fun mid => replay src mid [ys]) := by
    simpa only [List.flatten_cons, List.flatten_nil, List.append_nil, List.cons_append,
      List.nil_append] using
      (replay_flat src base ([xs] ++ [ys])).trans (replay_append src base [xs] [ys])
  simp only [install_iff, spans_append, Bool.and_eq_true, split,
    Logkeeper.Fold.guarded_append, join]
  constructor
  · rintro ⟨⟨a, b⟩, ⟨c, d⟩, ran⟩
    cases h : replay src base [xs] with
    | none => rw [h] at ran; contradiction
    | some mid =>
      rw [h] at ran
      exact ⟨mid, ⟨a, c, h⟩, b, by rw [directory_result h]; exact d, ran⟩
  · rintro ⟨mid, ⟨a, c, h⟩, b, d, ran⟩
    rw [directory_result h] at d
    rw [h]
    exact ⟨⟨a, b⟩, ⟨c, d⟩, ran⟩

variable {left right : Chunk V A} {tx : Retained.Tx A} {ops : List (Core.Op V)}

theorem installed_row
    (ran : install src base after through (left ++ .tx tx ops :: right) = some out) :
    out.2.lookup tx.request.slot = some ⟨tx.pos, tx.time,
      if (events [right]).any (masks tx) then none else
        some ⟨tx.request, tx.decision, tx.units⟩⟩ := by
  obtain ⟨_, legal, replayed⟩ := install_iff.mp ran
  have split : events [left ++ .tx tx ops :: right] =
      events [left] ++ .tx tx :: events [right] := by
    simp [events, Multi.Record.Item.events]
  rw [split, Logkeeper.Fold.guarded_append] at legal
  exact ReceiptReplay.installed_row replayed split legal.2.1

theorem no_second_append
    (ran : install src base after through (left ++ .tx tx ops :: right) = some out)
    (input : Multi.Record.Input V A) (same : input.turn.request.slot = tx.request.slot) :
    input.append? out.2.resumeState = none := by
  have hit := installed_row ran
  rw [← same] at hit
  exact out.2.occupied_no_append input _ hit

/-- A second grant at a later version is invalid even across erase or restore. -/
theorem duplicate (middle : Chunk V A) (other : Retained.Tx A) (more : List (Core.Op V))
    (same : other.request.slot = tx.request.slot) :
    install src base after through
      ((left ++ .tx tx ops :: middle) ++ .tx other more :: right) = none := by
  cases h : install src base after through
      ((left ++ .tx tx ops :: middle) ++ .tx other more :: right) with
  | none => rfl
  | some result =>
    obtain ⟨mid, first, second⟩ := (install_append _ _).mp h
    have hit := installed_row first
    have legal := (install_iff.mp second).2.1
    have fresh : mid.2.permits (.tx other) := legal.1
    change Retained.admissible (annotate mid.2 (Retained.project [])) other.request.slot at fresh
    simp [Retained.admissible, annotate, same, hit] at fresh

theorem hole (xs ys : Chunk V A) (item : Multi.Record.Item V A Command)
    (gap : item.version ≠ after + xs.length + 1) :
    install src base after through (xs ++ item :: ys) = none := by
  simp [install, spans_append, spans, gap]

/-- External agreement only. Historical legality discharges the slot guards.
The installation itself takes neither a historical state nor a validity proof. -/
theorem install_of_valid {prior : Retained.State A} {m next : Material}
    (coh : Coherent prior) (valid : Multi.Record.Valid src.producer prior items)
    (interval : spans after through items = true)
    (applied : advance src (some m) items = some next) :
    install src (m, directory prior) after through items =
      some (next, directory ((events [items]).foldl Retained.step prior)) := by
  have legal : orderedEvents prior (events [items]) := by
    simpa only [events, List.flatten_cons, List.flatten_nil, List.append_nil] using
      serialized_ordered valid.serialized
  have ran := (directory_realization prior coh _ legal).1
  refine install_iff.mpr ⟨interval, ((Logkeeper.Catalog.Factors.run_iff _ _ _ _ _).mp ran).1, ?_⟩
  change (advance src (some m) items).map
    (fun material => (material, (events [items]).foldl Directory.step (directory prior))) = _
  rw [applied, directory_suffix prior coh] <;> rfl

/-- Feed the same surviving page to the existing operational reader.
Logical versions may differ from physical positions by the stream basis. -/
theorem resume_installed {physical target : Nat} {bytes : List B}
    {frames : List (Core.Framed V)} {linked : Nat → List (Core.Framed V) → Bool}
    (terminal : physical + bytes.length = target)
    (opened : pageFrames src.basis src.openFrame physical bytes = some frames)
    (links : linked physical frames = true)
    (decoded : frames.mapM (src.codec.read src.basis) = some items)
    (ran : install src base after through items = some out) :
    resumePage src.basis src.openFrame src.codec (advance src) linked physical target base bytes =
      some out :=
  (resumePage_replay src linked physical target base bytes terminal opened links decoded).trans
    (install_iff.mp ran).2.2

#print axioms install_append
#print axioms installed_row
#print axioms no_second_append
#print axioms duplicate
#print axioms hole
#print axioms install_of_valid
#print axioms resume_installed

end RTDB.System.Multi.RecoveredImage.NonemptySuffix
