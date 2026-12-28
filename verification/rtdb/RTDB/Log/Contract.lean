import RTDB.Algebra.Replay
import RTDB.Core.Bounds
import Logkeeper.Contract

set_option autoImplicit false

/-!
The observations of one log in one incarnation.
A declared loss starts another history.
Positions are one-based and a trim changes availability, never the committed prefix.
The provider supplies the laws for a run as evidence.
No particular replica, protocol step, signature format or key store is visible here.
-/
namespace RTDB.Log.Contract

open _root_.Logkeeper.Contract

/-- RTDB binds a committed position to the key of its frame.
Completed destruction of that key excludes future recovery by the service.
The separate admission premise concerns the charge at grant time. -/
structure Run (Entry Key : Type) where
  history : LogHistory Entry
  log : LogRef
  replicated : ReplicatedLog history
  fencing : Fencing history
  durable : Durability history
  erasure : Erasure durable
  keyOf : Nat → Entry → Key
  destroyed : Key → Nat → Prop
  key_bound : ∀ {p entry i}, history.committed log p = some entry →
    destroyed (keyOf p entry) i → erasure.erasedAt log p i
  granted : Nat → Nat → Nat → Prop
  admission : ∀ {limit held charge}, granted limit held charge → admits limit held charge = true

variable {Entry Key : Type} (run : Run Entry Key)

/-- A verified proof selects the same record as the protected recovery path. -/
theorem recover_verified {proof : CommitProof} {p i : Nat} {entry : Entry}
    (shown : run.history.verified proof run.log p entry) (held : run.durable.protectedAt run.log p i) :
    run.durable.recoverableAt run.log p entry i :=
  run.durable.survives (run.replicated.proof_sound shown) held

/-- The proof still identifies the logical entry after access to it has ended. -/
theorem committed_after_erasure {proof : CommitProof} {p i j : Nat} {entry : Entry}
    (shown : run.history.verified proof run.log p entry)
    (gone : run.destroyed (run.keyOf p entry) i) (later : i ≤ j) :
    run.history.committed run.log p = some entry ∧ ¬ run.durable.recoverableAt run.log p entry j := by
  have known := run.replicated.proof_sound shown
  exact ⟨known, run.erasure.excluded (run.erasure.permanent (run.key_bound known gone) later)⟩

theorem fenced_commit {writer : Tenure} {cut p : Nat} {entry observed : Entry} {proof : CommitProof}
    (done : run.history.fenced writer run.log cut) (ack : run.history.appended writer run.log p entry)
    (shown : run.history.verified proof run.log p observed) :
    p ≤ cut ∧ entry = observed :=
  ⟨run.fencing.bounded done ack, run.replicated.append_agrees ack shown⟩

end RTDB.Log.Contract
