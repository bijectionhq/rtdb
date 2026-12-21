import RTDB.System.Multi.RecoveredImage

set_option autoImplicit false

namespace RTDB.System.Multi.RecoveredImage.ReceiptReplay

open RTDB.Core.Resolve

variable {B V A : Type} {src : Source B V A} {base out : Material × Directory A}
  {chunks : List (Chunk V A)} {front back : List (Retained.Event A)} {tx : Retained.Tx A}

/-- Reconstituting rows from the directory itself always agrees with their stamps.
No admission sample or writer head is needed. -/
private theorem coherent_base (d : Directory A) :
    Coherent (annotate d (Retained.project [])) := by
  intro k row t found body
  simp only [annotate] at found
  cases h : d.lookup k with
  | none => simp [h] at found
  | some entry =>
    rw [h] at found
    cases found
    cases b : entry.body with
    | none => simp [b] at body
    | some kept =>
      simp only [b, Option.map_some, Option.some.injEq] at body
      cases body
      exact ⟨rfl, rfl⟩

/-- Only the first installation needs a guard.
Even a malformed second grant cannot replace it in the total receipt fold.
This does not license a second grant in a serialized journal. -/
theorem grant_row {d : Directory A} (fresh : d.permits (.tx tx)) (tail : List (Retained.Event A)) :
    (tail.foldl Directory.step (d.step (.tx tx))).lookup tx.request.slot =
      some ⟨tx.pos, tx.time, if tail.any (masks tx) then none else
        some ⟨tx.request, tx.decision, tx.units⟩⟩ := by
  let r := annotate d (Retained.project [])
  change Retained.admissible r tx.request.slot at fresh
  have found : (Retained.step r (.tx tx)).rows tx.request.slot =
      some ⟨tx.pos, tx.time, some tx⟩ := by simp [Retained.step, fresh]
  change (tail.foldl Directory.step (directory (Retained.step r (.tx tx)))).lookup tx.request.slot = _
  rw [directory_suffix _ (coherent_step (coherent_base d) (.tx tx))]
  simp only [directory]
  rw [preserve_row tx tail _ _ found (.inr rfl)]
  cases tail.any (masks tx) <;> rfl

/-- The selected occurrence may lie inside a page.
The input is the actual joint replay result, so failed material installation
cannot be used to expose an otherwise computable directory. -/
theorem installed_row
    (installed : replay src base chunks = some out)
    (splitEvents : events chunks = front ++ .tx tx :: back)
    (fresh : (front.foldl Directory.step base.2).permits (.tx tx)) :
    out.2.lookup tx.request.slot = some ⟨tx.pos, tx.time,
      if back.any (masks tx) then none else some ⟨tx.request, tx.decision, tx.units⟩⟩ := by
  unfold replay at installed
  cases material : chunks.foldl (advance src) (some base.1) with
  | none => simp [material] at installed
  | some m =>
    rw [material, Option.map_some] at installed
    cases installed
    rw [splitEvents, List.foldl_append, List.foldl_cons]
    exact grant_row fresh back

/-- Silence at the slot preserves absence, even when other slots are granted.
This is a fact about the supplied events, not a certificate of complete delivery. -/
theorem untouched (d : Directory A) (k : Retained.Slot) (es : List (Retained.Event A))
    (empty : d.lookup k = none)
    (other : ∀ t, Retained.Event.tx t ∈ es → k ≠ t.request.slot) :
    (es.foldl Directory.step d).lookup k = none := by
  induction es generalizing d with
  | nil => exact empty
  | cons e es ih =>
    rw [List.foldl_cons]
    refine ih _ ?_ (fun t h => other t (List.mem_cons_of_mem _ h))
    cases e with
    | tx t =>
      have away := other t (by simp)
      simp only [Directory.step, directory, Retained.step]
      split <;> simp [annotate, away, empty]
    | floor _ | erase _ | restore _ _ =>
      simp [Directory.step, directory, Retained.step, Retained.redact, annotate, empty]

#print axioms installed_row
#print axioms untouched

end RTDB.System.Multi.RecoveredImage.ReceiptReplay
