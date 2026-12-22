import RTDB.System.Compose.Provenance
import RTDB.Core.Subset

/-!
Extra information needed to identify the individual turns on which a
writer emitted an acknowledgment. A recorded reply to an external client,
a durable receipt and the number of committed transactions are different
observations.
-/

set_option autoImplicit false

namespace RTDB.System.Compose.Acknowledges

variable {V : Type} {b : Backend V}

/-- Executable observation on one deployment turn. -/
def emitted (s : State b) (a : Action b) (db : DatabaseId) (through : Nat) : Bool :=
  match a with
  | .replica target node command =>
    match s.nodes node with
    | .running _ rs => decide (target = db) && decide (Writer.Session.Effect.ack through ∈ command.effects (rs db))
    | .stopped _ => false
  | _ => false

theorem emitted_iff {s : State b} {a : Action b} {db : DatabaseId} {through : Nat} :
    emitted s a db through = true ↔ Acknowledges s a db through := by
  cases a <;> simp [emitted, Acknowledges]
  next target node command =>
    cases live : s.nodes node <;> simp <;> grind

/-- Select the named turns relative to one start. The names can be
    sparse and their order is supplied by the observer. -/
def occurrences (db : DatabaseId) (through start : Nat) (names : List Nat)
    (run : Run (machine b)) : List Nat :=
  names.filter fun i => emitted (run.state (start + i)) (run.action (start + i)) db through

theorem occurrence_iff {run : Run (machine b)} {db : DatabaseId} {through start i : Nat}
    {names : List Nat} :
    i ∈ occurrences db through start names run ↔
      i ∈ names ∧ Acknowledges (run.state (start + i)) (run.action (start + i)) db through := by
  simp [occurrences, emitted_iff]

/-- Even with the whole state trace and all actions before an available
    acknowledgment known, each queried turn needs its own bit. -/
theorem capacity_iff {run : Run (machine b)} {db : DatabaseId} {through k : Nat}
    (ack : Acknowledges (run.state k) (run.action k) db through)
    {names : List Nat} (unique : names.Nodup) (width : Nat) :
    Core.Encoding.Fits
      (fun other : Run (machine b) => (∀ i, other.state i = run.state (min i k)) ∧
        ∀ i < k, other.action i = run.action i)
      (occurrences db through k names) width ↔ 2 ^ names.length ≤ width := by
  unfold occurrences
  refine Core.Encoding.Subset.capacity_iff unique ?_ width
  intro choose
  obtain ⟨other, states, earlier, _, answers⟩ := schedules ack choose
  refine ⟨other, ⟨states, earlier⟩, ?_⟩
  intro i _
  exact Bool.eq_iff_iff.mpr (emitted_iff.trans (answers i))

theorem window_bits {run : Run (machine b)} {db : DatabaseId} {through k : Nat}
    (ack : Acknowledges (run.state k) (run.action k) db through) (n bits : Nat) :
    Core.Encoding.Fits
      (fun other : Run (machine b) => (∀ i, other.state i = run.state (min i k)) ∧
        ∀ i < k, other.action i = run.action i)
      (occurrences db through k (List.range n)) (2 ^ bits) ↔ n ≤ bits := by
  rw [capacity_iff ack List.nodup_range, List.length_range, Core.Encoding.bits_order]

end RTDB.System.Compose.Acknowledges
