import RTDB.System.Multi.RecoveredRetry

set_option autoImplicit false

/-! # Inaccessible content and physical reclamation of one retry row

An erase redacts the body of a row whose recorded footprint carries the
unit and keeps its position and time (`Retained.redact`). That tombstone is
the only evidence that the slot was spent. For any later history,

* the tombstone survives every event (`Directory.tombstone_future`): no
  transaction, erase, restore or floor restores the body, so renewed access
  has nothing to read;
* a delayed status, retry or publication probe on that slot answers
  `unverifiable` at the original position until the horizon, then
  `expired`, never the original decision, a miss or a conflict
  (`Directory.delayed`);
* dropping the tombstone before the horizon changes the joint answer
  (`Directory.tombstone_not_reclaimable`), while dropping it afterwards does
  not (`Directory.tombstone_reclaimable`). Physical reclamation is a
  separate transition licensed by the horizon, not by the erase.

Readers of other slots are unaffected by either reclamation, since
`Directory.joint` quantifies over every probe and every future event.
-/

namespace RTDB.Core.Resolve.Retained

variable {A : Type}

/-- An occupied row whose body was redacted keeps its position and time and
stays bodiless under every event. -/
theorem tombstone_kept (s : State A) (k : Slot) (p : Pos) (t : Time) (e : Event A)
    (held : s.rows k = some ⟨p, t, none⟩) : (step s e).rows k = some ⟨p, t, none⟩ := by
  cases e with
  | tx tx =>
    by_cases h : admissible s tx.request.slot
    · have ne : k ≠ tx.request.slot := by
        intro same
        have empty := h.2
        rw [← same, held] at empty
        simp at empty
      simp [step, h, ne, held]
    · simp [step, h, held]
  | erase _ => simp [step, redact, held, Option.filter]
  | restore _ _ => simp [step, redact, held, Option.filter]
  | floor _ => simpa [step] using held

end RTDB.Core.Resolve.Retained

namespace RTDB.System.Multi.RecoveredImage

open RTDB.Core.Resolve

variable {A : Type}

theorem Directory.tombstone_step (d : Directory A) (k : Retained.Slot) (p : Core.Pos)
    (t : Core.Time) (e : Retained.Event A) (held : d.lookup k = some ⟨p, t, none⟩) :
    (d.step e).lookup k = some ⟨p, t, none⟩ := by
  have row : (annotate d (Retained.project [])).rows k = some ⟨p, t, none⟩ := by
    simp [annotate, held]
  have kept := Retained.tombstone_kept _ k p t e row
  simp [Directory.step, directory, kept, keep]

/-- A redacted body never returns, whatever happens later. -/
theorem Directory.tombstone_future (d : Directory A) (k : Retained.Slot) (p : Core.Pos)
    (t : Core.Time) (es : List (Retained.Event A)) (held : d.lookup k = some ⟨p, t, none⟩) :
    (es.foldl Directory.step d).lookup k = some ⟨p, t, none⟩ := by
  induction es generalizing d with
  | nil => exact held
  | cons e es ih => exact ih _ (Directory.tombstone_step d k p t e held)

/-- A delayed status, retry or publication probe of a tombstoned slot is
withheld at its position, or expired. It is never the original decision,
a miss or a conflict, so it can neither disclose nor reopen the slot. -/
theorem Directory.delayed (d : Directory A) (q : Retained.Query) (p : Core.Pos) (t : Core.Time)
    (es : List (Retained.Event A)) (n : Nat) (held : d.lookup q.slot = some ⟨p, t, none⟩) :
    (es.foldl Directory.step d).observe q n true true = .expired ∨
      (es.foldl Directory.step d).observe q n true true = .unverifiable p := by
  have kept := Directory.tombstone_future d q.slot p t es held
  generalize es.foldl Directory.step d = later at kept ⊢
  by_cases passed : Retained.reached later.floor q.slot.horizon = true
  · exact .inl (by simp [Directory.observe, Retained.observe, annotate, passed])
  · by_cases timed : Retained.lapsed later.floor q.slot t n = true
    · cases q with
      | status k =>
        exact .inr (by simp_all [Directory.observe, Retained.observe, annotate, Retained.Query.slot])
      | retry r =>
        exact .inl (by simp_all [Directory.observe, Retained.observe, annotate, Retained.Query.slot])
      | publish k i =>
        exact .inl (by simp_all [Directory.observe, Retained.observe, annotate, Retained.Query.slot])
    · cases q <;>
        exact .inr (by simp_all [Directory.observe, Retained.observe, annotate, Retained.Query.slot])

/-- Unlawful reclamation: before the horizon, dropping the tombstone is
observable through some probe or admission. -/
theorem Directory.tombstone_not_reclaimable (d : Directory A) (k : Retained.Slot) (p : Core.Pos)
    (t : Core.Time) (held : d.lookup k = some ⟨p, t, none⟩)
    (live : Retained.reached d.floor k.horizon = false) :
    d.joint ≠ (d.without k).joint := by
  intro same
  rcases (Directory.retire_expired d k).mp same with h | h
  · simp [live] at h
  · simp [held] at h

/-- Lawful reclamation: at the horizon, the row, the tombstone included,
leaves every present and future answer and admission unchanged. -/
theorem Directory.tombstone_reclaimable (d : Directory A) (k : Retained.Slot)
    (passed : Retained.reached d.floor k.horizon = true) :
    d.joint = (d.without k).joint :=
  (Directory.retire_expired d k).mpr (.inl passed)

end RTDB.System.Multi.RecoveredImage
