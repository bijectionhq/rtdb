import RTDB.System.Multi.CheckpointMaterial
import RTDB.Core.AdmissionQuotient

/-!
Project the decision for any future schedule out of a finite checkpoint.
The greatest transaction header is taken *before* pruning spent keys.
This suffices for append decisions. Recovering a retry or the particular
reason for a refusal requires different observations.
-/

set_option autoImplicit false

namespace RTDB.System.Multi.CheckpointMaterial
open RTDB.Core.Resolve
open RTDB.System.Multi.RecoveredImage

variable {A E : Type}

private def newest (prior : Option (Core.Pos × Core.Time)) (pair : Retained.Slot × Compact.Row A) :=
  let row := pair.2
  match prior with
  | none => some (row.pos, row.time)
  | some (p, t) => if p < row.pos then some (row.pos, row.time) else some (p, t)

private theorem maximum (xs : List (Retained.Slot × Compact.Row A)) (q : Core.Pos × Core.Time)
    (prior : Option (Core.Pos × Core.Time))
    (bounds : ∀ x ∈ xs, (x.2.pos, x.2.time) = q ∨ x.2.pos < q.1)
    (low : ∀ p, prior = some p → p = q ∨ p.1 < q.1)
    (attained : prior = some q ∨ ∃ x ∈ xs, (x.2.pos, x.2.time) = q) :
    xs.foldl newest prior = some q := by
  induction xs generalizing prior with
  | nil => simpa using attained
  | cons x xs ih =>
    obtain ⟨first, rest⟩ := List.forall_mem_cons.mp bounds
    rw [List.foldl_cons]
    apply ih _ rest
    · intro p hit
      cases prior with
      | none => exact (Option.some.inj hit) ▸ first
      | some r =>
        have prev := low r rfl
        simp only [newest] at hit
        split at hit
        · exact (Option.some.inj hit) ▸ first
        · cases hit; exact prev
    · rcases attained with h | ⟨y, mem, eq⟩
      · subst prior
        left
        have le : x.2.pos ≤ q.1 := first.elim
          (fun e => Nat.le_of_eq (congrArg Prod.fst e)) Nat.le_of_lt
        simp [newest, Nat.not_lt_of_ge le]
      · rcases List.mem_cons.mp mem with rfl | mem
        · left
          cases prior with
          | none => exact congrArg some eq
          | some r =>
            rcases low r rfl with rfl | less
            · simp [newest, ← eq]
            · rw [← eq] at less ⊢
              simp [newest, less]
        · exact Or.inr ⟨y, mem, eq⟩

/-- A concrete finite index. Headers of expired rows may still decide the
highest stamp but their keys cannot be accepted again. -/
structure Admission where
  floor : Option Core.Time
  lastTx : Option (Core.Pos × Core.Time)
  occupied : List Retained.Slot

def Payload.admission (page : Payload A E) : Admission :=
  ⟨page.floor, page.receipts.foldl newest none,
   page.receipts.filterMap fun x =>
     if Retained.reached page.floor x.1.horizon then none else some x.1⟩

/-- Interpret the index for the admission observer. The dummy row is an
occupancy marker only. No transaction body is recovered here. -/
def Admission.state (a : Admission) (A : Type) : Retained.State A :=
  ⟨a.floor, fun k => if k ∈ a.occupied then some ⟨0, 0, none⟩ else none, a.lastTx⟩

variable (fp : Retained.Request → Core.Digest) {es : List (Retained.Event A)} (effects : List E)

private theorem stamp_pack (k : Retained.Slot) (q : Core.Pos × Core.Time) :
    (directory (Retained.project es)).stamp k = some q ↔
      ∃ row, (k, row) ∈ (pack fp es effects).receipts ∧ (row.pos, row.time) = q := by
  rw [Directory.stamp, Option.map_eq_some_iff]
  constructor
  · rintro ⟨entry, hit, eq⟩
    exact ⟨Compact.project fp entry, lookup_mem (by rw [lookup_pack, hit]; rfl), eq⟩
  · rintro ⟨row, mem, eq⟩
    have lookup := mem_pack mem
    rw [lookup_pack, Option.map_eq_some_iff] at lookup
    obtain ⟨entry, hit, rfl⟩ := lookup
    exact ⟨entry, hit, eq⟩

theorem head_pack {orders : Retained.Orders A}
    (legal : Retained.Serialized orders (Retained.project []) es) :
    (pack fp es effects).admission.lastTx = (Retained.project es).lastTx := by
  obtain ⟨bounds, attained⟩ := directory_latest legal
  change (pack fp es effects).receipts.foldl newest none = _
  cases top : (Retained.project es).lastTx with
  | none =>
    cases h : (pack fp es effects).receipts with
    | nil => rfl
    | cons x xs =>
      obtain ⟨q, hit, _⟩ := bounds x.1 (x.2.pos, x.2.time)
        ((stamp_pack fp effects ..).mpr ⟨x.2, by rw [h]; exact List.mem_cons_self, rfl⟩)
      simp [top] at hit
  | some q =>
    apply maximum _ q
    · intro x mem
      obtain ⟨r, hit, le⟩ := bounds x.1 (x.2.pos, x.2.time)
        ((stamp_pack fp effects ..).mpr ⟨x.2, mem, rfl⟩)
      cases Option.some.inj (hit.symm.trans top)
      exact le
    · intro _ h; cases h
    · obtain ⟨k, hit⟩ := attained q top
      obtain ⟨row, mem, eq⟩ := (stamp_pack fp effects k q).mp hit
      exact Or.inr ⟨(k, row), mem, eq⟩

theorem occupied_pack (k : Retained.Slot) :
    k ∈ (pack fp es effects).admission.occupied ↔
      Retained.reached (Retained.project es).floor k.horizon = false ∧
        ((Retained.project es).rows k).isSome = true := by
  change k ∈ ((pack fp es effects).receipts.filterMap fun x =>
    if Retained.reached (Retained.project es).floor x.1.horizon then none else some x.1) ↔ _
  rw [List.mem_filterMap]
  constructor
  · rintro ⟨⟨j, row⟩, mem, chosen⟩
    change (if Retained.reached (Retained.project es).floor j.horizon then none else some j) =
      some k at chosen
    split at chosen
    · cases chosen
    · rename_i live
      cases chosen
      have hit := mem_pack mem
      rw [lookup_pack, directory] at hit
      cases h : (Retained.project es).rows k with
      | none => simp [h] at hit
      | some v => exact ⟨Bool.eq_false_iff.mpr live, rfl⟩
  · rintro ⟨live, present⟩
    obtain ⟨v, h⟩ := Option.isSome_iff_exists.mp present
    refine ⟨(k, Compact.project fp (keep v)), lookup_mem ?_, ?_⟩
    · rw [lookup_pack, directory]; simp [h]
    · simp [live]

theorem admissible_pack (k : Retained.Slot) :
    Retained.admissible ((pack fp es effects).admission.state A) k ↔
    Retained.admissible (Retained.project es) k := by
  simp only [Retained.admissible, Admission.state, occupied_pack]
  change Retained.reached (Retained.project es).floor k.horizon = false ∧ _ ↔ _
  cases Retained.reached (Retained.project es).floor k.horizon <;>
    cases (Retained.project es).rows k <;> simp

theorem admission_pack {orders : Retained.Orders A}
    (legal : Retained.Serialized orders (Retained.project []) es)
    (more : Retained.Orders A) (future : List (Retained.Event A)) :
    Retained.Serialized more ((pack fp es effects).admission.state A) future ↔
      Retained.Serialized more (Retained.project es) future :=
  ⟨Retained.serialized_transfer rfl (head_pack fp effects legal)
    (fun k _ => (admissible_pack fp effects k).mp),
   Retained.serialized_transfer rfl (head_pack fp effects legal).symm
    (fun k _ => (admissible_pack fp effects k).mpr)⟩

theorem append_pack {orders : Retained.Orders A}
    (legal : Retained.Serialized orders (Retained.project []) es)
    (t : Retained.Turn A) (x : Retained.Tx A) :
    Retained.judge ((pack fp es effects).admission.state A) t = .append x ↔
      Retained.judge (Retained.project es) t = .append x := by
  have one := admission_pack fp effects legal (fun _ => some t) [.tx x]
  change ((some t).map (Retained.judge ((pack fp es effects).admission.state A)) =
    some (.append x) ∧ True ↔ (some t).map (Retained.judge (Retained.project es)) =
    some (.append x) ∧ True) at one
  simpa only [Option.map_some, Option.some.injEq, and_true] using one

#print axioms head_pack
#print axioms occupied_pack
#print axioms admissible_pack
#print axioms admission_pack
#print axioms append_pack

end RTDB.System.Multi.CheckpointMaterial
