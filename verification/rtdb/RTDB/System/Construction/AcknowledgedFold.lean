import RTDB.System.Compose.ImageChain

set_option autoImplicit false

/-!
See spec/writer.allium.

A read of the log can carry the writer's prefix past a group that the writer sent, before the writer applies it. The fold
then took the records that the read gave, and not the ones the writer prepared. The writer may stand on the group's packet,
and a checkpoint may name it, only where both are the same records.

* `same_records`: equal digests at each position give equal records.
* `acknowledged_fold`: a fold that took records with the digests of the prepared ones is the fold of the prepared ones.
* `Control.positions_are_not_enough`: a fold that is compared by position alone can hold another record.

| Premise | What supplies it |
| --- | --- |
| `same` | `PublicationClaim::apply_frame` asks `Committed::require_folded` for each frame that the prefix passed. Its decision is Verus `packet::holds` (area `packet_turn`). |
| `apart` | The digest has no collision among the records at hand, as in `ImageChain`. |

A frame that the writer applies itself is the other case, `ImageChain.Consumed.acknowledged`. That a held digest is the one
of the record the fold took at that position is by reading (`Committed::read_back`).

Lean was not run on this file.
-/

namespace RTDB.System.Construction.AcknowledgedFold

open RTDB.System.Compose.ImageChain (Checkpoint Consumed)

variable {E S C D : Type}

theorem same_records (digest : E → D) : ∀ (taken prepared : List E),
    (∀ a ∈ taken, ∀ b ∈ prepared, digest a = digest b → a = b) →
    taken.map digest = prepared.map digest → taken = prepared
  | [], [], _, _ => rfl
  | [], _ :: _, _, same => by simp at same
  | _ :: _, [], _, same => by simp at same
  | a :: taken, b :: prepared, apart, same => by
    simp only [List.map_cons, List.cons.injEq] at same
    have first : a = b := apart a (by simp) b (by simp) same.1
    have rest : taken = prepared := same_records digest taken prepared
      (fun x held y other => apart x (by simp [held]) y (by simp [other])) same.2
    rw [first, rest]

/-- **The fold that a read brought past the writer's own group is the fold of the records the writer prepared.** -/
theorem acknowledged_fold {H : C → E → C} {base : C} {step : S → E → S} {parent : S} {start : Nat} {state : S}
    {cp : Checkpoint C} {seen taken prepared : List E} (digest : E → D)
    (consumed : Consumed H base step parent start (seen ++ taken) state cp)
    (apart : ∀ a ∈ taken, ∀ b ∈ prepared, digest a = digest b → a = b)
    (same : taken.map digest = prepared.map digest) :
    Consumed H base step parent start (seen ++ prepared) state cp :=
  same_records digest taken prepared apart same ▸ consumed

namespace Control

theorem positions_are_not_enough : ∃ taken prepared : List Bool, taken.length = prepared.length ∧ taken ≠ prepared :=
  ⟨[false], [true], rfl, by decide⟩

end Control

end RTDB.System.Construction.AcknowledgedFold
