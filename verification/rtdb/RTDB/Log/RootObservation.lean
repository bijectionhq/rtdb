import RTDB.Log.RootStore

set_option autoImplicit false

/-!
# The register's root at one observation

RTDB owns the root register. A read here is the projection at one authenticated observation, not the
return value of an earlier write. The caller must justify a consistent sample of head and register, tag
fidelity, and the binding of the catalog to the independently stored reference in that scope. There is no
atomic multi-object read assumption derived from a single CAS.

Lean was not run on this file.
-/

namespace RTDB.Log.RootObservation

open RTDB.Log.RootStore

/-- Db denotes the original database identity. Keep the pool explicit
even in projections which use a local number for Db. The head version,
writer epoch and register generation are three separate coordinates. -/
structure Scope (Db : Type) where
  db : Db
  pool : Nat
  segment : Nat
  version : Nat
  epoch : Nat
  generation : Nat
  through : Nat
  deriving DecidableEq

variable {Db D C V : Type} [DecidableEq Db] [DecidableEq D]

/-- Selection for one particular request, before delivery. A missing
observation, an unresolved catalog and a mismatch all lack authority.
No assertion about the outcome of an earlier mutation follows. -/
def observe (expected actual : Scope Db) (slot : Option C)
    (resolve : Scope Db → C → Option (RootRef Db D)) (key : RootRef Db D) :
    Option (RootRef Db D) :=
  if actual = expected ∧ key.db = actual.db ∧ key.through = actual.through then
    let found := slot.bind (resolve actual)
    if found = some key then found else none
  else none

variable {expected actual : Scope Db} {slot : Option C}
  {resolve : Scope Db → C → Option (RootRef Db D)} {key : RootRef Db D}

theorem exact_read :
    observe expected actual slot resolve key = some key ↔
      actual = expected ∧ key.db = actual.db ∧ key.through = actual.through ∧
        slot.bind (resolve actual) = some key := by
  by_cases same : actual = expected ∧ key.db = actual.db ∧ key.through = actual.through
  · simp [observe, same]
  · simp only [observe, same, ite_false]
    exact ⟨(by intro h; cases h), fun h => False.elim (same ⟨h.1, h.2.1, h.2.2.1⟩)⟩

/-- Current resolution and receiver membership are independent.
A historical completion can be reused only for the identical full key. -/
theorem transfer_iff (expected actual : Scope Db) (slot : Option C)
    (resolve : Scope Db → C → Option (RootRef Db D))
    (keys : List (RootRef Db D)) (durable : RootRef Db D → Option (Object Db D V))
    {policy : RootPolicy Db D} {hash : V → D} {noRoot : D}
    {candidate : RootWitness Db D} {obj : Object Db D V}
    (held : durable candidate.ref = some obj)
    (completed : RootWitness.Completed policy hash noRoot candidate obj.witness obj.loss obj.fetch) :
    Transfer (observe expected actual slot resolve candidate.ref, receiveMany durable keys)
      policy hash noRoot candidate obj ↔
      (actual = expected ∧ candidate.ref.db = actual.db ∧
        candidate.ref.through = actual.through ∧
        slot.bind (resolve actual) = some candidate.ref) ∧ candidate.ref ∈ keys := by
  rw [delivered_iff _ keys durable held completed, exact_read]

/-- Even identical reference bytes cannot rescue a delayed sample. -/
theorem stale (changed : actual.pool ≠ expected.pool ∨ actual.db ≠ expected.db ∨
    actual.segment ≠ expected.segment ∨ actual.version ≠ expected.version ∨
    actual.epoch ≠ expected.epoch ∨ actual.generation ≠ expected.generation ∨
    actual.through ≠ expected.through) :
    observe expected actual slot resolve key = none := by
  have different : actual ≠ expected := by
    intro same
    subst actual
    simp at changed
  simp [observe, different]

theorem substituted {other : RootRef Db D}
    (read : slot.bind (resolve actual) = some other)
    (changed : other.chain ≠ key.chain ∨ other.lastMasking ≠ key.lastMasking ∨
      other.root ≠ key.root ∨ other.db ≠ key.db ∨ other.through ≠ key.through) :
    observe expected actual slot resolve key = none := by
  have different : other ≠ key := by
    intro same
    subst other
    simp at changed
  simp [observe, read, different]

section Promotion

variable {Db D C V : Type} [DecidableEq Db] [DecidableEq D]
  {policy : RootPolicy Db D} {hash : V → D} {noRoot : D}
  {candidate : RootWitness Db D} {obj : Object Db D V}

/-- One synchronized object and one completed delivery set across a register edit.
The caller supplies the slot read at the new generation. Before the edit even
a complete copy is stranded. Afterwards replaying the old observation fails
even if a resolver would return the same reference at both generations. -/
theorem crash (scope : Scope Db) (slot : Option C)
    (resolve : Scope Db → C → Option (RootRef Db D))
    (store : RootRef Db D → Option (Object Db D V)) (keys : List (RootRef Db D))
    (pending : List (RootRef Db D × Object Db D V))
    (database : candidate.ref.db = scope.db) (cut : candidate.ref.through = scope.through)
    (completed : RootWitness.Completed policy hash noRoot candidate obj.witness obj.loss obj.fetch) :
    let next := { scope with generation := scope.generation + 1 }
    let durable := barrier store candidate.ref obj [] [] pending
    let disk := fun expected actual selected =>
      receiver (observe expected actual selected resolve candidate.ref) durable keys
    (¬ Transfer (disk scope scope none) policy hash noRoot candidate obj) ∧
    (¬ Transfer (disk next scope slot) policy hash noRoot candidate obj) ∧
    (Transfer (disk next next slot) policy hash noRoot candidate obj ↔
      slot.bind (resolve next) = some candidate.ref ∧ candidate.ref ∈ keys) := by
  intro next durable disk
  have held : durable candidate.ref = some obj :=
    synced_value store candidate.ref obj [] [] pending (by simp)
  have read := fun (a b : Scope Db) (s : Option C) =>
    RootObservation.transfer_iff a b s resolve keys durable held completed
  refine ⟨fun h => ?_, fun h => ?_, ?_⟩
  · have impossible := ((read scope scope none).mp h).1.2.2.2
    cases impossible
  · have stale := congrArg Scope.generation ((read next scope slot).mp h).1.1
    exact Nat.ne_of_lt (Nat.lt_succ_self scope.generation) stale
  · exact (read next next slot).trans (by simp [next, database, cut])

end Promotion

end RTDB.Log.RootObservation
