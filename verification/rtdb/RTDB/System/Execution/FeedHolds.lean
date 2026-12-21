import RTDB.Read.CutView
import RTDB.Core.Resolve
import RTDB.Log.Port
import RTDB.Reclaim.Log
import RTDB.Reclaim.Policy

set_option autoImplicit false

namespace RTDB.System.Execution

open Core

theorem live_suffix_root_bounds_trim {s : Reclaim.State} {name : Reclaim.RootId} {root : Reclaim.Root}
    {after through : Pos} (live : s.live name root) (suffix : root.target.suffix = some (after + 1))
    (applied : through ≤ s.head) (safe : Reclaim.TrimSafe s through) : through ≤ after := by
  apply Nat.le_of_not_gt
  intro beyond
  have atTrim : after + 1 ≤ through := Nat.succ_le_of_lt beyond
  have covered : s.expand root.target (.pos (after + 1)) :=
    Or.inr (Or.inr ⟨after + 1, after + 1, suffix, rfl, Nat.le_refl _, Nat.le_trans atTrim applied⟩)
  exact safe (after + 1) (Nat.succ_pos _) atTrim (.seed (Or.inr (Or.inr ⟨name, root, live, covered⟩)))

/-- A live suffix root keeps the page's starting cut at or above the port floor. -/
def retainedPageFromRoot {Slot : Type} {view : Log.View Slot} {s : Reclaim.State} {name : Reclaim.RootId}
    {root : Reclaim.Root} {after : Pos} (live : s.live name root) (suffix : root.target.suffix = some (after + 1))
    (available : after ≤ view.head) (sameHead : s.head = view.head) (sameFloor : s.floor = view.floor)
    (valid : s.inv) : Log.Page view where
  after := after
  through := view.head
  retained := by
    have floorWithin : view.floor ≤ view.head := view.floor_le_head
    rw [← sameFloor, ← sameHead] at floorWithin
    exact sameFloor ▸ live_suffix_root_bounds_trim live suffix floorWithin valid.2.1
  ordered := available
  available := Nat.le_refl _

theorem ending_session_keeps_live_feed_hold {before after : Reclaim.State} {name : Reclaim.RootId} {root : Reclaim.Root}
    {session : Incarnation} {hold : Nat} {why : Reclaim.Reason} {epoch : Option Epoch}
    (owner : root.owner = .hold hold) (live : before.live name root)
    (ended : Reclaim.apply before epoch (.endOwner (.session session) why) = .ok after) : after.live name root := by
  have drafted := (Reclaim.apply_sound ended).2.2
  simp only [Reclaim.draft] at drafted
  split at drafted <;> cases drafted
  · simpa [Reclaim.State.live, owner, Reclaim.put] using live
  · exact live

theorem feed_hold_ends_at_recorded_time {s : Reclaim.State} {name : Reclaim.RootId} {root : Reclaim.Root}
    {hold : Nat} {deadline : Nat → Option Time} {due before now : Time}
    (owner : root.owner = .hold hold) (live : s.live name root) (recorded : deadline hold = some due)
    (early : before < due) (reached : due ≤ now) :
    (Reclaim.expireFeedHolds s (some before) deadline).live name root ∧
      (Reclaim.expireFeedHolds s (some now) deadline).ended (.hold hold) = some .holdExpired := by
  have active : s.ended (.hold hold) = none := owner ▸ live.2.1
  refine ⟨?_, Reclaim.feed_hold_expires_at_assigned_time active recorded reached⟩
  simp [Reclaim.State.live, Reclaim.expireFeedHolds, owner, live.1, live.2.2, active, recorded, Int.not_le.mpr early]

/-- Use the same physical position for cut selection and the hold's dependency
    closure. At the deadline only this owner ends. Other roots may still protect
    every dependency, and advancing the readable floor is a separate act. -/
theorem held_historical_cut {s : Reclaim.State} {name : Reclaim.RootId} {root : Reclaim.Root}
    {hold cut : Nat} {deadline : Nat → Option Time} {due before now : Time}
    (owner : root.owner = .hold hold) (live : s.live name root) (recorded : deadline hold = some due)
    (early : before < due) (reached : due ≤ now)
    (covers : s.expand root.target (s.cutName cut)) (applied : cut ≤ s.head) :
    Read.CutView.select s.cutFloor s.head cut = .admitted ∧
    (∀ x, Reclaim.ReaderRetention.cutUses s x cut →
      ¬ (Reclaim.expireFeedHolds s (some before) deadline).grantable x) ∧
    ¬ (Reclaim.expireFeedHolds s (some now) deadline).live name root ∧
    ∀ floor, cut < floor → Read.CutView.select floor s.head cut = .retired := by
  obtain ⟨held, ended⟩ := feed_hold_ends_at_recorded_time owner live recorded early reached
  have retained : s.cutFloor ≤ cut := by
    rcases covers with direct | ⟨cuts, c, _, same, lower, _⟩ | ⟨_, _, _, impossible, _⟩
    · exact direct.2
    · exact (Reclaim.cut_name_identifies_database same).2.symm ▸ lower
    · cases impossible
  refine ⟨(Read.CutView.select_admitted_iff _ _ _).mpr ⟨retained, applied⟩, ?_, ?_,
    fun floor below => (Read.CutView.select_retired_iff _ _ _).mpr below⟩
  · intro x used grant
    exact grant.2.1 (Reclaim.ReaderRetention.cut_uses_is_reached held covers used)
  · intro still
    have active := still.2.1
    rw [owner, ended] at active
    contradiction

private def entries {Value : Type} (history : List (Option (Framed Value))) : List (Option (Entry Value)) :=
  history.map Core.frameEntry

/-- Administrative slots do not advance the history time used for feed-hold expiry. -/
theorem feed_expiry_has_no_clock_step {Value : Type} (port : Log.Port (Option (Framed Value)))
    {earlier later : Nat} {suffix : List (Option (Framed Value))}
    (history : (port.view later).history = (port.view earlier).history ++ suffix)
    (administrative : batches ((entries suffix).filterMap id) = [])
    (ledger : Reclaim.State) (deadline : Nat → Option Time) :
    Reclaim.expireFeedHolds ledger (Resolve.lastBatchTime (entries (port.view later).history)) deadline =
      Reclaim.expireFeedHolds ledger (Resolve.lastBatchTime (entries (port.view earlier).history)) deadline := by
  have same : Resolve.lastBatchTime (entries (port.view later).history) =
      Resolve.lastBatchTime (entries (port.view earlier).history) := by
    have projected : entries (port.view later).history = entries (port.view earlier).history ++ entries suffix := by
      simp [history, entries]
    unfold batches at administrative
    simp only [Resolve.lastBatchTime, projected, List.filterMap_append, batches, administrative, List.append_nil]
  rw [same]

theorem feed_expiry_is_idempotent (ledger : Reclaim.State) (historyTime : Option Time)
    (deadline : Nat → Option Time) :
    Reclaim.expireFeedHolds (Reclaim.expireFeedHolds ledger historyTime deadline) historyTime deadline =
      Reclaim.expireFeedHolds ledger historyTime deadline := by
  have ended := funext (fun owner => show
    (Reclaim.expireFeedHolds (Reclaim.expireFeedHolds ledger historyTime deadline) historyTime deadline).ended owner =
      (Reclaim.expireFeedHolds ledger historyTime deadline).ended owner from by
      cases owner <;> cases historyTime <;> simp [Reclaim.expireFeedHolds, Option.or_assoc])
  cases ledger
  simp only [Reclaim.expireFeedHolds, Reclaim.State.mk.injEq, true_and, and_true] at *
  exact ended

end RTDB.System.Execution
