import RTDB.System.Multi.Withdrawal
import RTDB.System.Multi.ServingReservation
import RTDB.System.Compose.ControlEmission

set_option autoImplicit false

namespace RTDB.System.Multi.Withdrawal

open Schedule
open ServingAuthority (Samples Eligible Live Through)
open Compose (DatabaseId SessionId)

variable {x : Samples} {db : DatabaseId} {n : Nat}

/-- Every claim-free suffix ending at a selected admission excludes a
withdrawn starting state. This quantifies over each possible intervening
cut. Correspondence of the samples to the actual calls remains external. -/
def Unwithdrawn (x : Samples) (db : DatabaseId) : Prop :=
  ∀ n, n < 7 → ∀ (w : W) (es : List Event),
    (∀ e ∈ es, ∀ root wall, e ≠ Event.claim root wall) →
    exec fixed w es = x.occupant (9 + n) db ⟨0, 2⟩ 2 → w.phase ≠ .withdrawn

theorem continuous (live : Through x db) : Unwithdrawn x db := by
  intro i hi w es nc observed gone
  have serving := (live i hi).serving
  rw [← observed, (stopped gone es nc).1, gone] at serving
  contradiction

/-- Withdraw just this holder before the indicated call. Keep even the
old grant readable, and keep the earlier samples exactly as they were. -/
noncomputable def revoke (x : Samples) (db : DatabaseId) (n : Nat) : Samples :=
  { x with occupant := fun slot d id epoch =>
      if 9 + n ≤ slot ∧ d = db ∧ id = ⟨0, 2⟩ ∧ epoch = 2 then
        (x.occupant (9 + n) db ⟨0, 2⟩ 2).onWithdraw
      else x.occupant slot d id epoch }

theorem interrupted (live : Live x db n) (inside : n < 7) :
    let y := revoke x db n
    (∀ slot, slot < 9 + n → y.occupant slot = x.occupant slot) ∧
    Eligible (y.grants (9 + n)) db ⟨0, 2⟩ 2 ∧
    ¬ Through y db ∧
    ∀ i, n ≤ i → ¬ Live y db i ∧
      ∀ entry, ¬ Appends (y.occupant (9 + i) db ⟨0, 2⟩ 2) entry := by
  intro y
  have gone (i : Nat) (later : n ≤ i) :
      (y.occupant (9 + i) db ⟨0, 2⟩ 2).phase = .withdrawn := by
    simp [y, revoke, later, W.onWithdraw, live.serving]
  have blocked (i : Nat) (later : n ≤ i) : ¬ Live y db i := by
    intro active
    have phase := active.serving
    rw [gone i later] at phase
    contradiction
  refine ⟨?_, live.eligible, fun h => blocked n (Nat.le_refl _) (h n inside), ?_⟩
  · intro slot earlier
    funext d id epoch
    simp [y, revoke, Nat.not_le_of_lt earlier]
  · intro i later
    exact ⟨blocked i later, (stopped (gone i later) [] (by simp)).2⟩

/-- The weaker deployment relation still sends exactly this frame.
No change to the issuer, installed ledger, ballot or pending queue is
needed to separate transport from a freshly sampled serving seat. -/
theorem rawSend {V : Type} {backend : Compose.Backend V} {s : Compose.State backend}
    {apps : DatabaseId → Compose.Database.Replica} {cover proposal : Nat}
    (live : Live x db n) (inside : n < 7)
    (ready : Compose.ControlEmission.Ready s db ⟨0, 2⟩ apps 2 cover proposal)
    (tip : (backend.journal s.log db).view.head = 8 + n)
    (f : Core.Framed V) (pos : f.pos = 9 + n) :
    let cmd := Compose.Database.Command.submit (8 + n) f.stored.digest
    Compose.Next s (.replica db 0 cmd) (s.applyCommand db ⟨0, 2⟩ apps cmd) ∧
    Compose.emitted s (.replica db 0 cmd) =
      [Compose.SuccessorAppend.request db ⟨0, 2⟩ 2 (8 + n) proposal f] ∧
    ¬ Through (revoke x db n) db ∧
    ∀ entry, ¬ Appends ((revoke x db n).occupant f.pos db ⟨0, 2⟩ 2) entry := by
  have transport := ready.emit f (by omega)
  dsimp only at transport
  rw [tip] at transport
  have stop := interrupted live inside
  refine ⟨transport.1, transport.2, stop.2.2.1, ?_⟩
  rw [pos]
  exact (stop.2.2.2 n (Nat.le_refl _)).2

end RTDB.System.Multi.Withdrawal
